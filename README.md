# Cassandra por dentro — GDCOC0098

Laboratório D1–D6 com Cassandra 5.0.9, Docker Compose e Python.

## Reprodução
Com Docker (motor Linux), Docker Compose e Python 3.11 ou 3.12 instalados, execute na raiz:

```sh
python -m pip install -r requirements.txt
python lab.py --evidencias evidencias/nova-rodada
```

O script inicia o Cassandra, executa os seis experimentos, grava os logs e encerra os recursos da rodada. Use um diretório novo a cada execução.

## Entrega
O relatório e as evidências originais fazem parte do pacote de entrega separado.
