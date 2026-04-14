#!/bin/bash

SYMBOL="BTCUSDT"
BASE_URL="https://data.binance.vision/data/futures/um/monthly/aggTrades/$SYMBOL"



MONTHS=(
  "2020-01" "2020-02" "2020-03" "2020-04" "2020-05" "2020-06" 
  "2020-07" "2020-08" "2020-09" "2020-10" "2020-11" "2020-12"
  "2021-01" "2021-02" "2021-03" "2021-04" "2021-05" "2021-06" 
  "2021-07" "2021-08" "2021-09" "2021-10" "2021-11" "2021-12"
  "2022-01" "2022-02" "2022-03" "2022-04" "2022-05" "2022-06" 
  "2022-07" "2022-08" "2022-09"
  "2022-10" "2022-11" "2022-12"
  "2023-01" "2023-02" "2023-03" "2023-04" "2023-05" "2023-06" 
  "2023-07" "2023-08" "2023-09" "2023-10" "2023-11" "2023-12"
  "2024-01" "2024-02" "2024-03" "2024-04" "2024-05" "2024-06" 
  "2024-07" "2024-08" "2024-09" "2024-10" "2024-11" "2024-12" 

"2025-01" "2025-02" "2025-03" "2025-04" "2025-05" "2025-06" "2025-07" "2025-08" "2025-09" "2025-10" "2025-11" "2025-12" "2026-01" "2026-02" "2026-03"
)




for month in "${MONTHS[@]}"; do
    ZIP_FILE="${SYMBOL}-aggTrades-${month}.zip"
    CSV_FILE="${SYMBOL}-aggTrades-${month}.csv"
    PARQUET_FILE="${SYMBOL}-agg-${month}.parquet"
    URL="${BASE_URL}/${ZIP_FILE}"

    if [ -f "$PARQUET_FILE" ]; then
        echo "⏭️ $PARQUET_FILE уже готов, пропускаю."
        continue
    fi

    echo "------------------------------------------"
    echo "📡 Шаг 1: Скачиваю $month..."
    wget -q --show-progress "$URL" -O "$ZIP_FILE"

    if [ -f "$ZIP_FILE" ]; then
        echo "📦 Шаг 2: Распаковываю..."
        unzip -o "$ZIP_FILE"
        rm "$ZIP_FILE"

        echo "⚡ Шаг 3: Конвертирую в Parquet..."
        # Используем простейший Python-скрипт
        python3 -c "
import polars as pl
import os
import sys

csv_path = '$CSV_FILE'
parquet_path = '$PARQUET_FILE'

try:
    # Читаем CSV, игнорируя ошибки строк и автоматически определяя заголовки
    df = pl.read_csv(csv_path, infer_schema_length=10000, ignore_errors=True)
    df.write_parquet(parquet_path, compression='zstd')
    print(f'✅ Успешно: {parquet_path}')
    os.remove(csv_path) # Удаляем CSV после конвертации
except Exception as e:
    print(f'❌ Ошибка при конвертации: {e}')
"
    else
        echo "❌ Ошибка: Не удалось скачать $month"
    fi
done

echo "🎉 Все готово! Все файлы в формате .parquet"
