# CleanNotionDatabases

Script em Go que **deleta (arquiva) todos os itens de uma database do Notion**.

O Notion não possui endpoint de exclusão em massa: cada página é arquivada
individualmente via `PATCH /v1/pages/{id}` com `{"archived": true}`. As páginas são
descobertas paginando `POST /v1/databases/{id}/query`. Arquivar é a forma de "deletar"
do Notion — os itens podem ser restaurados manualmente da lixeira.

## Recursos

- **Respeita os limites da API** — limitador de taxa global (token bucket) em ~3 req/s
  compartilhado por todos os workers.
- **Backoff + Retry-After** — trata `429`/`529` respeitando o header `Retry-After`, com
  backoff exponencial e jitter; também repete erros `5xx` e de rede.
- **Paralelismo** — pool de workers deleta em paralelo enquanto a listagem ainda está em
  andamento (produtor/consumidor via channels). A vazão total continua limitada pelo
  rate limiter.
- **Logs estruturados** de todo o processo (`log/slog`).
- **Modo dry-run** e **confirmação interativa** para segurança.
- **Sem dependências externas** (somente stdlib).

## Pré-requisitos

1. Criar uma integração interna em https://www.notion.so/my-integrations e copiar o token.
2. Compartilhar a database alvo com a integração (menu `•••` → *Connections* → sua integração).
3. Obter o **Database ID** (os 32 caracteres na URL da database).

## Uso

```bash
export NOTION_TOKEN="secret_xxx"
export NOTION_DATABASE_ID="xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"

# 1. Prévia — lista o que seria deletado, sem deletar nada:
go run . -dry-run

# 2. Deleta de verdade (pede confirmação "yes"):
go run .

# Sem prompt (ex.: em automação):
go run . -yes

# Ajustar concorrência e taxa:
go run . -workers 4 -rate 3
```

### Flags

| Flag         | Padrão | Descrição                                             |
|--------------|--------|-------------------------------------------------------|
| `-token`     | `$NOTION_TOKEN`       | Token da integração do Notion          |
| `-database`  | `$NOTION_DATABASE_ID` | ID da database                         |
| `-workers`   | `3`    | Nº de workers concorrentes de deleção                 |
| `-rate`      | `3`    | Máximo de requisições por segundo (global)            |
| `-dry-run`   | `false`| Apenas lista, não deleta                              |
| `-yes`       | `false`| Pula a confirmação interativa                         |

## Variante: `tarefas-ai` (database "Tarefas AI Database")

Cópia especializada em `cmd/tarefas-ai/` que age **somente** na database
**Tarefas AI Database** e deleta **apenas os itens onde o campo `Event Id` não é vazio**.

- Database ID já vem por padrão (`2a2bca5d3ca880eeab9eddc4d56a7e5e`), mas pode ser
  sobrescrito por `-database` / `NOTION_DATABASE_ID`.
- O filtro é aplicado **no lado do servidor** (`Event Id` é rich_text →
  `is_not_empty`), então itens vazios nunca são buscados nem deletados.
- Campo verificável via flag `-property` (padrão `"Event Id"`).

```bash
# Prévia — lista só os itens com Event Id preenchido:
go run ./cmd/tarefas-ai -dry-run

# Deleta de verdade (pede confirmação):
go run ./cmd/tarefas-ai
```

## Build

```bash
# ferramenta genérica
go build -o cleannotiondb .
./cleannotiondb -dry-run

# variante Tarefas AI
go build -o tarefas-ai ./cmd/tarefas-ai
./tarefas-ai -dry-run
```

## Observações

- Arquivar não apaga permanentemente; os itens ficam na lixeira da database.
- `Ctrl-C` cancela graciosamente as requisições em andamento.
