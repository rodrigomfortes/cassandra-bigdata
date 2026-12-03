"""Laboratorio descartavel de um no. Executar com Docker Desktop ativo."""
import argparse
import concurrent.futures
import datetime as dt
import json
import os
from pathlib import Path
import random
import re
import shlex
import subprocess
import sys
import threading
import time
import uuid

from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
EV = ROOT / 'evidencias'
PROJECT = ''
PORT = 0
KS = 'engine_lab'
BASE = "2026-11-01T10:00:00Z"
WHERE = f"estacao='A320' AND ts='{BASE}'"
TABLE = f'{KS}.leituras'
SELECT = f'SELECT estacao, ts, temp, writetime(temp) AS versao FROM {TABLE} WHERE {WHERE}'
LOG = None
LOCK = threading.Lock()
RESULTS = {}

def log(s):
    with LOCK:
        print(s, flush=True)
        with LOG.open('a', encoding='utf-8') as f:
            f.write(str(s) + '\n')

def stage(name):
    global LOG
    LOG = EV / f'{name}.txt'
    LOG.write_text('', encoding='utf-8')
    log(f'=== {name} | {dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")} ===')

def cmd(*args, check=True, record=True, timeout=900):
    full = ['docker', 'compose', '--project-name', PROJECT, *args]
    p = subprocess.run(full, capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=timeout)
    if record:
        log('$ ' + shlex.join(full))
        log(p.stdout + p.stderr)
        log(f'codigo de saida: {p.returncode}')
    if check and p.returncode:
        raise RuntimeError(f'Comando falhou: {full}\n{p.stderr}')
    return p.stdout

def shell(script):
    return cmd('exec', '-T', 'cassandra', 'bash', '-lc', script)

def node(*args):
    return cmd('exec', '-T', 'cassandra', 'nodetool', *args)

def connect():
    deadline = time.monotonic() + 360
    err = None
    while time.monotonic() < deadline:
        c = Cluster(['127.0.0.1'], port=PORT, connect_timeout=5, control_connection_timeout=5,
                    protocol_version=4)
        try:
            s = c.connect()
            s.default_timeout = 60
            return c, s
        except Exception as exc:
            err = exc
            c.shutdown()
            time.sleep(4)
    raise RuntimeError('Cassandra nao ficou pronto na porta publicada pelo Compose.') from err


def register_port():
    global PORT
    PORT = int(cmd('port', 'cassandra', '9042').strip().rsplit(':', 1)[1])

def query(s, sql, label='', params=None, display=True):
    if display:
        log(f'{label} CQL> {sql};')
        if params is not None:
            log(f'parametros: {params!r}')
    rows = list(s.execute(SimpleStatement(sql, consistency_level=ConsistencyLevel.ONE), params))
    if display:
        for r in rows:
            log(str(r))
    return rows

def stats(table='leituras'):
    return node('tablestats', f'{KS}.{table}')

def files(table):
    return shell(f'for d in /var/lib/cassandra/data/{KS}/{table}-*; do if [ -d "$d" ]; then find "$d" -maxdepth 1 -type f -printf "%f %s bytes\\n"; fi; done | sort')

def dump_offline(table, name):
    # Ferramentas offline: nunca ler SSTables ativas com sstabledump.
    cmd('stop', 'cassandra')
    try:
        script = f'''set -e
for f in /var/lib/cassandra/data/{KS}/{table}-*/*-Data.db; do
  [ -f "$f" ] || exit 2
  echo "=== $f ==="
  if command -v sstabledump >/dev/null; then sstabledump "$f"; else /opt/cassandra/tools/bin/sstabledump "$f"; fi
  printf '\\n'
done'''
        args = ('run', '--rm', '--no-deps', '--entrypoint', '/bin/bash', 'cassandra', '-lc', script)
        if table == 'leituras' and name.startswith('D4'):
            log('$ ' + shlex.join(('docker', 'compose', '--project-name', PROJECT, *args)))
            out = cmd(*args, record=False)
            log('Extrato inicial do dump pos-compactacao (arquivo completo: ' + name + '):')
            log('\n'.join(out.splitlines()[:55]))
        else:
            out = cmd(*args)
        (EV / name).write_text(out, encoding='utf-8')
    finally:
        cmd('start', 'cassandra')
        register_port()
    return connect()

def live_metrics(raw):
    def num(field):
        m = re.search(r'^\s*' + re.escape(field) + r':\s*(\d+)', raw, re.M)
        if not m:
            raise RuntimeError(f'Metrica ausente: {field}. Consulte tablestats.')
        return int(m.group(1))
    return {'sstables': num('SSTable count'), 'bytes': num('Space used (live)')}


def sstable_temperatures(raw):
    # sstabledump pode terminar em "]" sem quebra de linha antes do próximo cabeçalho.
    headers = re.finditer(r'(?m)(?:^|(?<=\]))=== (.+-Data\.db) ===[ \t]*\n', raw)
    decoder = json.JSONDecoder()
    physical = {}
    for header in headers:
        name = header.group(1).rsplit('/', 1)[-1]
        partitions, _ = decoder.raw_decode(raw[header.end():].lstrip())
        physical[name] = [
            str(cell['value'])
            for partition in partitions
            for row in partition['rows']
            for cell in row.get('cells', [])
            if cell['name'] == 'temp' and 'value' in cell
        ]
    if not physical:
        raise ValueError('Nenhuma SSTable reconhecida no dump.')
    return physical


def run():
    stage('00_ambiente')
    cmd('up', '-d', '--build')
    register_port()
    c, s = connect()
    server = query(s, 'SELECT release_version, data_center FROM system.local')[0]
    RESULTS['ambiente'] = {'versao': server.release_version, 'data_center': server.data_center,
                           'projeto': PROJECT, 'porta': PORT}
    dc = server.data_center.replace("'", "''")
    query(s, f"CREATE KEYSPACE {KS} WITH replication = {{'class':'NetworkTopologyStrategy','{dc}':1}} AND durable_writes=true")
    query(s, f"CREATE TABLE {TABLE} (estacao text, ts timestamp, temp double, PRIMARY KEY (estacao, ts)) WITH compaction={{'class':'SizeTieredCompactionStrategy','enabled':'false'}} AND compression={{'enabled':'false'}}")
    query(s, f"CREATE TABLE {KS}.durabilidade (id int PRIMARY KEY, payload text) WITH compaction={{'class':'SizeTieredCompactionStrategy','enabled':'false'}}")
    node('status')

    stage('D1_estrutura_fisica')
    t0 = time.time_ns() // 1000
    query(s, f"INSERT INTO {TABLE} (estacao, ts, temp) VALUES ('A320','{BASE}',27.9) USING TIMESTAMP {t0}")
    read = query(s, SELECT)[0]
    initial_metrics = live_metrics(stats())
    log('Arquivos antes do flush:')
    before_flush = files('leituras')
    assert initial_metrics['sstables'] == 0 and '-Data.db' not in before_flush
    assert read.estacao == 'A320' and read.temp == 27.9 and read.versao == t0
    node('flush', KS, 'leituras')
    flushed = live_metrics(stats())
    assert flushed['sstables'] >= 1
    first_files = files('leituras')
    c.shutdown()
    c, s = dump_offline('leituras', 'D1_sstabledump.json.txt')
    d1_dump = (EV / 'D1_sstabledump.json.txt').read_text(encoding='utf-8')
    assert '"A320"' in d1_dump and re.search(r'"value"\s*:\s*27\.9\b', d1_dump)
    RESULTS['D1'] = {'valor': read.temp, 'timestamp_us': t0, 'antes': initial_metrics,
                     'depois': flushed, 'arquivos': first_files.splitlines()}

    stage('D2_durabilidade')
    shell("grep -E '^commitlog_(sync|segment_size)' /etc/cassandra/cassandra.yaml")
    log('ANTES: segmentos alocados (arquivos podem ser pre-alocados).')
    inventory = r"""find /var/lib/cassandra/commitlog -maxdepth 1 -name 'CommitLog-*.log' -printf '%f %s %b\n' | sort"""
    def log_segments():
        raw = shell(inventory)
        segments = {name: int(blocks) * 512 for name, size, blocks in
                    (line.split() for line in raw.splitlines() if line.strip())}
        log(f'{len(segments)} segmentos, {sum(segments.values())} bytes alocados (st_blocks × 512)')
        return segments
    segments_before = log_segments()
    stats('durabilidade')
    rng = random.Random(320)
    alphabet = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789'
    p = s.prepare(f'INSERT INTO {KS}.durabilidade (id,payload) VALUES (?,?)')
    p.consistency_level = ConsistencyLevel.ONE
    # 512 * 48 KiB = 24 MiB de carga logica, suficiente para rotacao de segmentos de 8 MiB.
    log('Carga: 512 INSERTs de 49152 bytes de payload (24 MiB), mais marcador.')
    for i in range(512):
        payload = ''.join(rng.choices(alphabet, k=49152))
        s.execute(p, (i, payload))
    query(s, f"INSERT INTO {KS}.durabilidade (id,payload) VALUES (-1,'A320-recuperacao')")
    log('DEPOIS da carga:')
    segments_after = log_segments()
    assert len(segments_after) > len(segments_before) or sum(segments_after.values()) > sum(segments_before.values()), (
        'Crescimento do commit log não demonstrado.')
    no_sstable = live_metrics(stats('durabilidade'))
    before = files('durabilidade')
    if no_sstable['sstables'] != 0 or '-Data.db' in before:
        raise RuntimeError('Houve flush automatico da tabela de durabilidade; experimento inconclusivo. Reduza carga ou aumente heap/memtable.')
    query(s, f'SELECT id,payload FROM {KS}.durabilidade WHERE id=-1')
    c.shutdown()
    cmd('kill', '-s', 'SIGKILL', 'cassandra')
    cmd('ps', '-a')
    cid = cmd('ps', '-aq', 'cassandra').strip()
    state = subprocess.check_output(['docker','inspect','--format','{{.State.ExitCode}}',cid], text=True).strip()
    log(f'$ docker inspect --format {{{{.State.ExitCode}}}} {cid}\n{state}')
    assert state == '137', state
    cmd('start', 'cassandra')
    register_port()
    c, s = connect()
    recovered = query(s, f'SELECT id,payload FROM {KS}.durabilidade WHERE id=-1')
    total = query(s, f'SELECT count(*) AS total FROM {KS}.durabilidade')[0].total
    out = cmd('logs', '--no-color', 'cassandra', record=False)
    (EV / 'D2_log_servidor.txt').write_text(out, encoding='utf-8')
    replay = [line for line in out.splitlines() if re.search(r'replay|commit.?log', line, re.I)]
    for line in replay:
        log(line)
    if not recovered or recovered[0].payload != 'A320-recuperacao' or total != 513:
        raise RuntimeError(f'Recuperacao incompleta: {total} linhas.')
    log('Marcador recuperado e contagem confirmada: ' + str(total))
    RESULTS['D2'] = {'antes': segments_before, 'depois': segments_after,
                     'sstables_pre_kill': no_sstable['sstables'], 'exit_code': int(state),
                     'marcador': recovered[0].payload, 'linhas': total, 'log_replay': replay}

    stage('D3_concorrencia_versoes')
    a = s
    b = c.connect()
    b.default_timeout = 60
    b_antes = query(b, SELECT, 'B antes')[0]
    t1 = time.time_ns() // 1000
    query(a, f'UPDATE {TABLE} USING TIMESTAMP {t1} SET temp=28.4 WHERE {WHERE}', 'A')
    b_depois = query(b, SELECT, 'B depois (mesma sessao B)')[0]
    assert (b_antes.temp, b_antes.versao, b_depois.temp, b_depois.versao) == (27.9, t0, 28.4, t1)
    node('flush', KS, 'leituras')
    # A e B escrevem em paralelo, timestamps distintos para resolver sem ambiguidade.
    t2 = time.time_ns() // 1000
    barrier = threading.Barrier(2)
    def writer(session, timestamp, temp, label):
        barrier.wait(timeout=15)
        query(session, f'UPDATE {TABLE} USING TIMESTAMP {timestamp} SET temp={temp} WHERE {WHERE}', label)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(writer, a, t2, 29.1, 'A concorrente')
        f2 = ex.submit(writer, b, t2 + 1, 30.2, 'B concorrente')
        f1.result(); f2.result()
    r = query(b, SELECT, 'B vencedor')[0]
    assert r.temp == 30.2 and r.versao == t2 + 1, r
    node('flush', KS, 'leituras')
    # Uma chegada posterior com timestamp mais antigo nao substitui o valor vencedor.
    query(a, f'UPDATE {TABLE} USING TIMESTAMP {t2-1} SET temp=99.9 WHERE {WHERE}', 'A atrasado')
    r = query(b, SELECT, 'B apos escrita atrasada')[0]
    assert r.temp == 30.2 and r.versao == t2 + 1, r
    node('flush', KS, 'leituras')
    cmd('exec', '-T', 'cassandra', 'cqlsh', '-e', f'TRACING ON; {SELECT};')
    files('leituras')
    c.shutdown()
    c, s = dump_offline('leituras', 'D3_versoes_sstabledump.json.txt')
    versions_dump = (EV / 'D3_versoes_sstabledump.json.txt').read_text(encoding='utf-8')
    physical = sstable_temperatures(versions_dump)
    assert any('27.9' in values and '28.4' not in values for values in physical.values()), physical
    assert any('28.4' in values and '27.9' not in values for values in physical.values()), physical
    log('Valores nas SSTables antes da compactação: ' + json.dumps(physical))
    RESULTS['D3'] = {'B_antes': list((b_antes.temp, b_antes.versao)),
                     'B_depois': list((b_depois.temp, b_depois.versao)),
                     'A_concorrente': [29.1, t2], 'B_concorrente': [30.2, t2+1],
                     'A_atrasado': [99.9, t2-1], 'vencedor': [r.temp, r.versao],
                     'versoes_fisicas': physical}

    stage('D4_compactacao')
    # Mesmas 400 chaves, quatro rodadas: varias SSTables com versoes redundantes.
    ins = s.prepare(f'INSERT INTO {TABLE} (estacao,ts,temp) VALUES (?,?,?)')
    ins.consistency_level = ConsistencyLevel.ONE
    base_dt = dt.datetime(2026,11,1,10,tzinfo=dt.timezone.utc)
    for rnd in range(4):
        for i in range(1,401):
            s.execute(ins, ('A320', base_dt + dt.timedelta(minutes=i), 20.0 + rnd + i/1000))
        node('flush', KS, 'leituras')
    log('ANTES:')
    before = live_metrics(stats())
    files('leituras')
    count_before = query(s, f'SELECT count(*) AS total FROM {TABLE}')[0].total
    node('compact', KS, 'leituras')
    node('compactionstats')
    log('DEPOIS:')
    after = live_metrics(stats())
    files('leituras')
    count_after = query(s, f'SELECT count(*) AS total FROM {TABLE}')[0].total
    retained = query(s, SELECT)[0]
    log(json.dumps({'antes':before,'depois':after,'linhas_antes':count_before,'linhas_depois':count_after}, indent=2))
    assert count_before == count_after == 401
    assert after['sstables'] < before['sstables'] and after['bytes'] < before['bytes']
    assert (retained.temp, retained.versao) == (r.temp, r.versao)
    c.shutdown()
    c, s = dump_offline('leituras', 'D4_pos_compactacao_sstabledump.json.txt')
    RESULTS['D4'] = {'antes': before, 'depois': after, 'linhas_antes': count_before,
                     'linhas_depois': count_after, 'valor_10h': retained.temp}

    stage('D5_RUM')
    # Tamanho logico definido: UTF-8 da estacao + timestamp 64b + double 64b.
    # Desconsidera serializacao/metadados; soma por linha, mesmo com chave de particao compartilhada.
    logical = count_after * (len('A320'.encode('utf-8')) + 8 + 8)
    metrics = {'linhas':count_after,'bytes_logicos':logical,
               'antes':before,'depois':after,
               'M_antes':before['bytes']/logical,'M_depois':after['bytes']/logical,
               'reducao_percentual':100*(1-after['bytes']/before['bytes'])}
    log(json.dumps(metrics, indent=2))
    (EV / 'D5_metricas.json').write_text(json.dumps(metrics, indent=2), encoding='utf-8')
    RESULTS['D5'] = metrics

    stage('D6_busca_vetorial')
    query(s, f'CREATE TABLE {KS}.vetores (id int PRIMARY KEY, descricao text, embedding vector<float,3>)')
    query(s, f"CREATE INDEX vetor_sai ON {KS}.vetores (embedding) USING 'sai' WITH OPTIONS = {{'similarity_function':'COSINE'}}")
    ann = f'SELECT id, descricao FROM {KS}.vetores ORDER BY embedding ANN OF [1.0,0.0,0.0] LIMIT 1'
    query(s, f"INSERT INTO {KS}.vetores (id,descricao,embedding) VALUES (1,'chuva',[0.0,1.0,0.0])")
    query(s, f"INSERT INTO {KS}.vetores (id,descricao,embedding) VALUES (2,'vento',[0.0,0.0,1.0])")
    node('flush', KS, 'vetores')
    before_vectors = files('vetores')
    baseline = query(s, ann, 'Busca antes')[0]
    assert baseline.id in (1, 2)
    query(s, f"INSERT INTO {KS}.vetores (id,descricao,embedding) VALUES (3,'calor',[1.0,0.0,0.0])")
    # Nenhum sleep/flush entre ACK e consulta: teste de visibilidade local.
    immediate = query(s, ann, 'Busca imediatamente apos ACK')[0]
    assert immediate.id == 3, immediate
    stats('vetores')
    pre_flush_vectors = files('vetores')
    assert pre_flush_vectors == before_vectors
    node('flush', KS, 'vetores')
    after_vectors = files('vetores')
    assert any('SAI' in file for file in set(after_vectors.splitlines()) - set(pre_flush_vectors.splitlines()))
    hit = query(s, ann, 'Busca apos flush')
    assert hit and hit[0].id == 3, hit
    c.shutdown()
    RESULTS['D6'] = {'resultado_antes': list(baseline), 'resultado_imediato': list(immediate),
                     'resultado_apos_flush': list(hit[0]), 'arquivos_antes': before_vectors.splitlines(),
                     'arquivos_depois': after_vectors.splitlines()}
    log('D1-D6 concluídas com as verificações do script.')

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidencias', type=Path, help='Diretório novo para esta coleta. Por padrão, cria uma subpasta em evidencias/.')
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    run_id = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    PROJECT = ('engines-' + run_id).lower()
    EV = args.evidencias or (EV / run_id)
    EV.mkdir(parents=True, exist_ok=False)
    stage('00_preparacao')
    try:
        run()
    except Exception as exc:
        log(f'ERRO: {exc!r}')
        (EV / 'STATUS.txt').write_text(f'EXECUCAO INTERROMPIDA em {LOG.name}: {exc!r}\n', encoding='utf-8')
        raise
    else:
        (EV / 'STATUS.txt').write_text('D1-D6 CONCLUÍDAS.\n', encoding='utf-8')
    finally:
        (EV / 'resultados.json').write_text(json.dumps(RESULTS, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')
        stage('00_encerramento')
        server_log = cmd('logs', '--no-color', 'cassandra', check=False, record=False)
        (EV / 'servidor_completo.txt').write_text(server_log, encoding='utf-8')
        cmd('down', '-v', check=False)
        print(f'Evidências: {EV}')
