@echo off
setlocal
REM 9.3.3 MySQL / Elasticsearch 만 내린다. kdg 브로커와 Connect 는 그대로 둔다.
set "ROOT=%~dp0..\.."
docker compose -p kdg-ch09-external -f "%ROOT%\docker\ch09\compose-ch09-mysql-elasticsearch.yml" down
if errorlevel 1 exit /b 1
echo kdg-ch09-external down. 볼륨은 남습니다.
exit /b 0
