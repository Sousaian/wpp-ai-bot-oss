# Persistência Chatwoot: instalação e cutover

## Contrato

Compose principal monta `chatwoot_redis_data:/data` no Redis e
`chatwoot_storage:/app/storage` em Rails/Sidekiq. Nomes reais derivam do projeto,
sem nomes globais. Redis usa AOF e `appendfsync everysec`: perda de aproximadamente
um segundo é possível em crash; isso não é garantia de entrega exatamente uma vez.
Backup precisa incluir esses dois stores **e** Postgres Chatwoot, de forma coerente.
AOF não substitui backup; o volume de uploads também não.

Rails/Sidekiq aguardam Redis healthy e preparo de banco concluído com sucesso.
Health exige CLI bem-sucedido e resposta `PONG`, não só exit zero: `LOADING`,
`MISCONF`, erro ou conexão recusada recusam readiness. Janela inicial de 60s para
carregar AOF, seguida de 12 tentativas de 5s; timeout de cada probe 3s. Bases maiores
podem precisar de janela operacional revisada. Redis healthy não atesta callbacks
nem um teste de escrita em disco. `depends_on` não para consumidores já rodando.
Prepare conserva Redis started: preparação de schema não exige novo gate de cache.

## Instalação nova

Somente bootstrap limpo: nenhum container, volume, backup ou dado anterior do projeto (ver
[gate pré-redeploy](#gate-pré-redeploy-obrigatório-instalação-existente)).
Após gates de build/preflight (sem `--check-volumes`)/configuração e autorização
operacional, `up` cria volumes novos do projeto. Validar mounts via `docker inspect`, configuração Redis
(`CONFIG GET appendonly appendfsync`) e readiness antes de callbacks. Testar upload
sintético e fila sintética numa cópia isolada. Não mudar projeto de uma instalação
existente para contornar inventário: isso seleciona outros volumes e outro banco.

## Instalação existente: inventário antes de recriar

Adicionar mounts **não migra** estado antigo. Redis pode usar volume anônimo;
uploads podem estar na camada gravável de Rails, em mount externo ou storage remoto.
Novo volume pode parecer vazio mesmo com Postgres apontando para anexos existentes.
Não executar `up --force-recreate`, `down -v`, `rm -v` ou prune antes de preservar
os dados. Os volumes antigos devem permanecer até aprovação do cutover e retenção.

1. Fechar ingress/callbacks e demais produtores. Inventariar projeto, digest e IDs
   exatos de Rails, Sidekiq, Redis e Postgres. `docker compose ps -a` lista candidatos;
   `docker inspect <ID>` identifica labels/mounts/configuração. Conferir IDs um a um,
   inclusive one-offs; não selecionar arbitrariamente primeira linha. Saída pode
   conter segredos: manter local, nunca anexar a issue pública.
2. Verificar configuração de storage Active Storage e seus destinos reais.
   Inventariar anexos referenciados pelo Postgres e arquivos de **ambos** containers.
   Não presumir que `/app/storage` é fonte se serviço usa storage remoto.
3. Drenar jobs em andamento e parar Rails/Sidekiq e ferramentas que possam escrever.
   Registrar filas/retries/scheduled/dead/in-flight por contagens e classes, sem
   expor payload. Se não for possível garantir quiescência, abortar cutover.
4. Com Redis antigo ainda disponível, fazer snapshot persistente controlado e
   verificar conclusão e erros de persistência. Parar Redis antes de copiar store.
   Registrar se usava RDB ou AOF, diretório e formato real (Redis 7 usa manifest e
   múltiplos arquivos AOF). Preservar diretório inteiro, não só um arquivo `.aof`.
5. Criar backup privado com permissões restritas. `docker cp <ID>:/app/storage/. <destino>`
   resgata camada gravável de container **parado ainda existente**; para mounts,
   copiar volume/destino inventariado. Fazer backup separado de cada origem;
   conflitos de caminhos exigem conciliação e checksum, nunca sobrescrita cega.
   Preservar UID/GID/modos. Backupear Redis parado e Postgres consistentemente com
   os anexos. Registrar tamanhos/checksums/contagens e testar restauração isolada.

## Restauração isolada e cutover

1. Criar cópia sem acesso a WhatsApp/providers/SMTP reais, com projeto distinto e
   secrets sintéticos. Não apontar dois processos Redis ao mesmo diretório de dados.
2. Restaurar Postgres, uploads e Redis em volumes de staging, preservando originais.
   Volume Redis vazio com AOF ligado **não importa automaticamente** RDB antigo.
   Se origem é somente RDB, ensaiar carregamento em Redis isolado da mesma versão
   com AOF desligado; conferir dados, ativar AOF e aguardar rewrite completo, sem
   erros (`INFO persistence`). Preservar a cópia RDB original. Se origem é AOF,
   restaurar manifest e todos os segmentos com proprietário/modos corretos.
3. Ensaiar novo Compose/pins, preparar banco e validar mounts e configuração.
   Conferir Redis healthy, contagens e membros sintéticos de filas sem executá-los
   contra serviços reais. Conferir checksums/UID/GID e leitura/escrita de uploads
   pelos usuários efetivos Rails/Sidekiq; verificar anexos no banco, não só arquivo.
4. Docker não renomeia volumes: staging de outro projeto não se transforma no
   destino operacional. Antes do `up`, criar e popular os nomes exatos
   `<COMPOSE_PROJECT_NAME>_chatwoot_redis_data` e
   `<COMPOSE_PROJECT_NAME>_chatwoot_storage` do projeto aprovado. Inventariar com
   `docker volume inspect` antes de criar: se já existem, conferir labels,
   proprietário lógico, conteúdo e backup; não sobrescrever nem apagar por inferência.
   Se ausentes, `docker volume create <nome-exato-aprovado>` cria o destino;
   copiar do staging validado com ferramenta isolada de preservação de arquivos
   (origem somente leitura, destino sem Redis/Rails/Sidekiq escrevendo), incluindo
   manifest/segmentos AOF e preservando UID/GID/modos. Validar checksums/contagens
   e associação exata projeto→volume antes de liberar consumidores.
   Compose NÃO protege contra adoção errada: pode adotar nome exato pré-existente
   mesmo com label de outro projeto. Conferir labels e conteúdo, não só o nome;
   `--check-volumes` verifica existência dos oito nomes, não certifica seus dados.
   Esse gate falha até os dois stores novos existirem (fail-closed esperado).
   Não mudar COMPOSE_PROJECT_NAME para adotar staging. Repetir snapshot final
   quiescente se houve qualquer escrita após ensaio. Só então executar o
   [gate pré-redeploy](#gate-pré-redeploy-obrigatório-instalação-existente) e
   recriar consumidores autorizados; reabrir ingress gradualmente após teste
   funcional sintético.
5. Em falha, manter ingress fechado. Fazer rollback para conjunto coerente anterior
   (Compose/imagens/banco/Redis/uploads), não misturar store antigo com banco novo.
   Jobs podem precisar de reconciliação de efeitos externos antes de replay;
   rollback cego pode duplicar envio. Não apagar stores novos/antigos automaticamente.

## Gate pré-redeploy obrigatório (instalação existente)

Instalação existente = qualquer projeto com container, volume, backup ou dado
anterior, inclusive restauração em host novo. Nela, o primeiro `up`/`run` deste
release que cria/recria serviços (inclusive `up chatwoot-prepare`) exige, antes e
com o mesmo candidato/projeto/fase:

```bash
scripts/release_preflight.sh .env --expected-project "$COMPOSE_PROJECT_NAME" --phase legacy --check-volumes
```

(`--phase outbox` após cutover aprovado; `--require-smtp` em VPS.) Só prosseguir
com `PREFLIGHT_RESULT ... failures=0`; qualquer `required_project_volume_missing`
mantém serviços parados (o motivo também cobre daemon Docker inacessível ou sem
permissão: diagnosticar antes de voltar ao inventário/restauração). Não criar
volume vazio só para passar o gate (vazio só se o inventário verificado da origem
estava vazio), não omitir a flag e não trocar projeto. Repetir o gate se volumes,
candidato, projeto ou imagem mudarem depois dele, inclusive entre prepare e
consumidores. O gate não tem lock: nada pode criar/remover volumes entre o gate e
o `up`.

Camadas distintas; uma não substitui outra:

| Camada | Quem verifica | O que prova | O que NÃO prova |
| --- | --- | --- | --- |
| Existência de nome | `--check-volumes` (consulta automática quando a flag é passada; passá-la é dever do operador) | `docker volume inspect` retorna os oito nomes `<projeto>_<volume>` | Labels, dono, conteúdo, frescor |
| Identidade | Operador, `docker volume inspect` por nome | Volume criado pelo Compose: labels `com.docker.compose.project`/`com.docker.compose.volume` iguais ao projeto/chave. Criado no passo 4 com `docker volume create`: não tem essas labels; registrar nome exato, data e origem da criação. Ambos: driver esperado, nenhum container de outro projeto montando (`docker ps -a --filter volume=<nome>`) | Dados corretos |
| Dados | Operador, ferramenta isolada somente leitura | Checksums/contagens/UID/GID/modos conferem com manifesto do backup; Redis com manifest+segmentos AOF; Postgres coerente com anexos | Que o serviço sobe saudável |
| Backup | Passos 1–5 acima, antes de criar/popular | Cópia privada, quiescente e coerente dos stores e do Postgres | Restaurabilidade sem ensaio |
| Restauração | Cópia isolada + população dos nomes exatos | Ensaio sem providers reais; destino populado a partir do staging validado | Upgrade de produção |
| Readiness | Após o `up`, antes do ingress | Redis `PONG` exato, `chatwoot-prepare` `exited 0`, mounts/config, upload/fila sintéticos | Entrega a providers reais |

Ordem: backup → restauração isolada → criar/popular nomes exatos → identidade e
dados → preflight `--check-volumes` → `chatwoot-prepare` guardado (procedimento
em [operação Chatwoot](mapa-do-projeto/operacao-e-validacao.md#preparação-do-banco-chatwoot);
recusa do guard é parada, sem bypass) → consumidores → readiness → ingress.
Identidade e dados ficam registrados antes do gate; gate verde não os dispensa.

Bootstrap limpo (instalação nova, nenhum dos oito volumes, container ou backup do
projeto) continua sem `--check-volumes`: os volumes só existem após o `up`. Se
qualquer dos oito nomes já existir, não é bootstrap limpo; seguir esta seção.
Hoje essa classificação é manual; o preflight não a detecta. Omitir a flag em
instalação existente pula a consulta de nomes sem gerar falha.

Consumidores: em instalação existente, Rails/Sidekiq (`chatwoot`,
`chatwoot-sidekiq`) e demais escritores já foram parados no passo 3 do inventário
e permanecem parados durante gate e prepare. `depends_on` não para consumidores em
execução; um `up` sem nome de serviço também os iniciaria. Só iniciá-los após gate
verde e `chatwoot-prepare` `exited 0` pelo procedimento guardado.
Diagnósticos de modelo sempre ativos: ver
[seção própria](#diagnósticos-sempre-ativos-de-persistência); não substituem a flag.

Follow-up de automação (não implementado; pertence ao dono do preflight):
modo explícito de instalação (ex.: nova vs. existente) que recuse bootstrap com
qualquer dos oito volumes presentes e exija `--check-volumes` em existente;
conferência de identidade no gate (labels Compose ou proveniência registrada de
volume criado manualmente); e um wrapper de redeploy que
execute gate e `up` sem janela. Até existir, este gate é procedimento obrigatório
do operador, não garantia aplicada pelo código.

Upgrade real de instalação preexistente, migração RDB→AOF com dados operacionais,
conciliação de anexos e restauração de backup de cliente não estão homologados por
este changeset. Exigem ensaio em cópia e aprovação independente. Provas sintéticas
de recriação com volumes novos não certificam migração transparente.

O serviço `chatwoot-prepare` executa `bundle exec ruby /app/scripts/prepare_guard.rb`,
com o guard montado somente para leitura, antes da tarefa Rails. O guard consulta
PostgreSQL sem inicializar o ambiente Rails e mantém um advisory lock durante o
processo filho. Autoriza banco vazio ou preparado com metadados Rails de produção;
configuração ambígua, banco inexistente ou dados sem esses metadados bloqueiam a
preparação. O `statement_timeout` padrão da imagem fixada é aceito; redirecionamento
de `search_path` é recusado. Em recusa, inspecione e restaure offline; não há bypass.
Isso não substitui backup/restauração nem migra os stores existentes.

## Diagnósticos sempre ativos de persistência

Toda execução do preflight (com ou sem `--check-volumes`) avalia o contrato de
persistência em cada um dos três modelos Compose resolvidos (all-profiles, default
explícito e deploy sem `-f`) e emite só chave/motivo fixos, nunca valores:

| Chave | Motivo | Falha significa |
| --- | --- | --- |
| `CHATWOOT_REDIS_PERSISTENCE` | `chatwoot_redis_aof_contract_required` | Serviço `chatwoot-redis` ausente/inválido; comando efetivo diferente de exatamente `redis-server --appendonly yes --appendfsync everysec` (pares em qualquer ordem); entrypoint sobrescrito; working_dir diferente de padrão/`/data`; ou `/data` sem exatamente um volume gravável `chatwoot_redis_data` do projeto (tmpfs/bind/config/secret/mount aninhado, volume externo, nome alheio, `driver_opts` ou opções de volume) |
| `CHATWOOT_STORAGE_MOUNT` | `chatwoot_storage_mount_shadowed_or_missing` | `chatwoot` ou `chatwoot-sidekiq` ausente, ou `/app/storage` de qualquer um deles sem exatamente um volume gravável `chatwoot_storage` do projeto, ou sombreado pelas mesmas formas |

Ambas provam só o contrato do modelo: não consultam o daemon por volumes, não
verificam existência, labels, conteúdo nem backup. Falha = corrigir Compose,
override ou candidato e repetir todos os gates; não criar, popular ou remover
volumes por causa delas e não contornar. São distintas de `--check-volumes`
(`VOLUME_*` `required_project_volume_missing`): verdes não dispensam a flag que o
[gate pré-redeploy](#gate-pré-redeploy-obrigatório-instalação-existente) exige.
