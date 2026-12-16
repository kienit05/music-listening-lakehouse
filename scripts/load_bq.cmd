@echo off
rem Nạp dữ liệu Gold lên BigQuery cho một batch.
rem Usage (Cloud SDK Shell, đứng ở thư mục gốc repo):
rem     scripts\load_bq.cmd 2026-11-26
setlocal
set BATCH=%1
if "%BATCH%"=="" (
    echo Thieu ngay batch. Vi du: scripts\load_bq.cmd 2026-11-26
    exit /b 1
)
set DAY=%BATCH:-=%

set PROJECT=steady-scope-517212-a9
set DATASET=music
set LOC=asia-southeast1
set OUT=data\export\full

echo === Nap fact_listens, partition %DAY% ===
call :load "fact_listens$%DAY%" "%OUT%\fact_%BATCH%" || exit /b 1

for %%t in (dim_artist dim_client dim_date dim_release dim_track dim_user mart_daily_listens mart_top_artists) do (
    echo === Nap %%t ===
    call :load "%%t" "%OUT%\%%t" || exit /b 1
)

echo === Kiem tra tren BigQuery ===
bq query --nouse_legacy_sql < sql\quality\bq_checks.sql || exit /b 1
python scripts\quality\reconcile_counts.py || exit /b 1
echo === XONG: nap va doi chieu batch %BATCH% dat ===
exit /b 0

:load
set TARGET=%~1
set SRC=%~2
if not exist "%SRC%" (
    echo Khong thay thu muc %SRC%. Da chay bq_export.py chua?
    exit /b 1
)
for %%f in ("%SRC%\part-*.parquet") do (
    bq --project_id=%PROJECT% --location=%LOC% load --replace --source_format=PARQUET %DATASET%.%TARGET% "%%f" || exit /b 1
)
exit /b 0