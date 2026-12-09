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

Após gates de build/preflight/configuração e autorização operacional, `up` cria
volumes novos do projeto. Validar mounts via `docker inspect`, configuração Redis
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
4. Aprovar explicitamente quais volumes restaurados serão os destinos do projeto
   operacional. Registrar associação exata projeto→volume; não renomear projeto
   para adotar recursos por inferência. Repetir snapshot final quiescente se houver
   qualquer escrita após ensaio. Só então recriar consumidores autorizados e
   reabrir ingress gradualmente, após gates e teste funcional sintético.
5. Em falha, manter ingress fechado. Fazer rollback para conjunto coerente anterior
   (Compose/imagens/banco/Redis/uploads), não misturar store antigo com banco novo.
   Jobs podem precisar de reconciliação de efeitos externos antes de replay;
   rollback cego pode duplicar envio. Não apagar stores novos/antigos automaticamente.

Upgrade real de instalação preexistente, migração RDB→AOF com dados operacionais,
conciliação de anexos e restauração de backup de cliente não estão homologados por
este changeset. Exigem ensaio em cópia e aprovação independente. Provas sintéticas
de recriação com volumes novos não certificam migração transparente.
