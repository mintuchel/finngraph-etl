# Migrations

`versions/` 에 Postgres DDL 을 둔다. 파일 이름은 Flyway 명명 규칙(`V{n}__{설명}.sql`)을 따른다. `V1__baseline.sql` 하나에 전체 스키마가 들어 있고, 이후 변경은 `V2` 부터 이어진다.

- 로컬에서는 `docker/db/initdb/002_run_migrations.sh` 가 **db 볼륨 최초 생성 시 한 번** `versions/*.sql` 을 파일 이름 순서대로 적용한다. 볼륨이 이미 있으면 initdb 는 다시 돌지 않으므로, 스키마를 바꾼 뒤에는 `docker compose down -v` 로 볼륨을 내리고 다시 기동한다.
- 데이터를 지우지 않고 이미 있는 DB 에 새 파일만 적용하려면 `psql "$DATABASE_URL" -f migrations/versions/V{n}__*.sql` 로 직접 넣는다.
- 모든 파일은 반복 적용해도 안전하게(`IF NOT EXISTS`) 작성한다. 이미 적용된 스키마를 바꿀 때는 `V2` 부터 새 파일을 추가한다.
