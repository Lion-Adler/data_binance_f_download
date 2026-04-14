"""
╔══════════════════════════════════════════════════════════════════════╗
║           FOOTPRINT BUILDER — Batch Processing Engine               ║
║  Строим футпринт из ленты сделок BTCUSDT, не убивая RAM             ║
╚══════════════════════════════════════════════════════════════════════╝

Алгоритм:
  1. Читаем каждый месячный .parquet батчами (chunk by chunk)
  2. Для каждой сделки:
       candle_time = floor(transact_time, '1H')   ← биржевое UTC-время
       price_level = round(price, TICK_DECIMALS)   ← тик = $0.1 для BTC
  3. Аккумулируем в словарь:
       acc[(candle_time, price_level)] → [bid_vol, ask_vol]
  4. После каждого файла — сбрасываем аккумулятор в parquet (append mode)
  5. На выходе: один большой footprint.parquet

Математика агрегации:
  is_buyer_maker = True  → тейкер ПРОДАЁТ → bid_vol  += quantity
  is_buyer_maker = False → тейкер ПОКУПАЕТ → ask_vol += quantity

Итоговый дисбаланс давления:
  delta(t, p) = ask_vol(t, p) - bid_vol(t, p)
"""

import os
import glob
import time
from pathlib import Path
from collections import defaultdict

import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

# ──────────────────────────────────────────────────────────────────────
#  КОНФИГУРАЦИЯ
# ──────────────────────────────────────────────────────────────────────

# Директория с исходными данными (месячные .parquet файлы)
DATA_DIR = Path(".")

# Паттерн файлов
FILE_PATTERN = "BTCUSDT-agg-*.parquet"

# Выходной файл
OUTPUT_FILE = Path("BTCUSDT-footprint-1h.parquet")

# Временной фрейм свечи (pandas offset alias)
# '1h' = 1 час, '30min', '15min' — можно менять
TIMEFRAME = "1h"

# Тик прайса: до скольки знаков округляем цену (0.1 = 1 знак после запятой)
# BTC на Binance торгуется с тиком $0.1 → TICK_DECIMALS = 1
TICK_DECIMALS = 1

# Размер батча при чтении одного файла (строки)
# ~500k строк × 7 колонок × ~40 байт ≈ 140 MB — комфортно для RAM
BATCH_SIZE = 500_000

# Минимальный объём для включения уровня (фильтр шума)
# Уровни с суммарным объёмом < MIN_VOLUME_THRESHOLD будут отброшены
MIN_VOLUME_THRESHOLD = 0.0  # 0.0 = не фильтруем, включаем всё

# ──────────────────────────────────────────────────────────────────────
#  СХЕМА ВЫХОДНОГО PARQUET
# ──────────────────────────────────────────────────────────────────────

# Определяем схему явно — это даёт нам контроль над типами и
# позволяет корректно аппендить данные в файл по частям.
SCHEMA = pa.schema([
    pa.field("candle_time",  pa.timestamp("ms", tz="UTC")),  # начало свечи UTC
    pa.field("price_level",  pa.float64()),                   # ценовой уровень $
    pa.field("bid_vol",      pa.float64()),                   # объём продаж (маркет-селл)
    pa.field("ask_vol",      pa.float64()),                   # объём покупок (маркет-бай)
    pa.field("delta",        pa.float64()),                   # ask_vol - bid_vol
    pa.field("total_vol",    pa.float64()),                   # суммарный объём на уровне
])


# ──────────────────────────────────────────────────────────────────────
#  КЛАСС АККУМУЛЯТОРА (ключевая структура)
# ──────────────────────────────────────────────────────────────────────

class FootprintAccumulator:
    """
    Хранит промежуточные данные футпринта в памяти.
    
    Внутренняя структура:
        self.data: dict[(candle_time_ms: int, price_level: float)] 
                       → [bid_vol: float, ask_vol: float]
    
    Использует целочисленный ключ времени (ms) вместо Timestamp
    для максимальной скорости хэширования Python dict.
    
    Сложность доступа: O(1) amortized (хэш-таблица)
    """
    
    def __init__(self):
        # defaultdict(list) не подходит — нам нужны именно два float значения.
        # Используем defaultdict с lambda → [bid, ask]
        self.data: dict = defaultdict(lambda: [0.0, 0.0])
        self.total_trades = 0
    
    def process_batch(self, df: pd.DataFrame) -> None:
        """
        Принимает батч DataFrame и аккумулирует объёмы.
        
        Параметры:
            df: pandas DataFrame с колонками:
                - transact_time (int64, unix ms)
                - price (float64)
                - quantity (float64)
                - is_buyer_maker (bool)
        
        Математика:
            candle_time = floor(transact_time / T) * T
            где T = количество мс в 1 часе = 3_600_000
        
        Векторизованные операции numpy → скорость >> цикл по строкам.
        """
        
        # ── 1. Вычисляем начало часовой свечи ──────────────────────
        # floor division на количество мс в 1 часе
        # Пример: 1756684800283 ms → floor(/ 3600000) * 3600000
        #         = 487968 * 3600000 = 1756684800000 (точный час UTC)
        
        HOUR_MS = 3_600_000  # 1 час в миллисекундах
        
        candle_ms = (df["transact_time"].values // HOUR_MS) * HOUR_MS
        # candle_ms: numpy array int64
        
        # ── 2. Округляем цену до тика ──────────────────────────────
        # round(price, 1) → $108208.3 останется $108208.3
        # Это наш ценовой уровень футпринта
        price_levels = np.round(df["price"].values, TICK_DECIMALS)
        
        # ── 3. Разделяем на bid/ask по is_buyer_maker ──────────────
        quantities = df["quantity"].values
        is_buyer_maker = df["is_buyer_maker"].values
        
        # Маска для bid (продажи) и ask (покупки)
        bid_mask = is_buyer_maker        # True  → тейкер продаёт → bid
        ask_mask = ~is_buyer_maker       # False → тейкер покупает → ask
        
        # ── 4. Аккумулируем в словарь ─────────────────────────────
        # К сожалению, полная векторизация тут невозможна из-за 
        # группировки по уникальным ключам — используем numpy unique
        # для ускорения вместо построчного цикла.
        
        # Формируем составные ключи как structured array
        # Используем pandas groupby — это быстрее чем Python loop
        
        df_work = pd.DataFrame({
            "candle_ms":   candle_ms,
            "price_level": price_levels,
            "bid_qty":     np.where(bid_mask, quantities, 0.0),
            "ask_qty":     np.where(ask_mask, quantities, 0.0),
        })
        
        # Группируем и суммируем — pandas использует C-extensions под капотом
        grouped = df_work.groupby(["candle_ms", "price_level"], sort=False)[
            ["bid_qty", "ask_qty"]
        ].sum()
        
        # Переносим результат в аккумулятор
        for (cms, plvl), row in grouped.iterrows():
            key = (cms, plvl)
            self.data[key][0] += row["bid_qty"]
            self.data[key][1] += row["ask_qty"]
        
        self.total_trades += len(df)
    
    def to_dataframe(self) -> pd.DataFrame:
        """
        Конвертирует аккумулятор в pandas DataFrame.
        Добавляет производные колонки: delta, total_vol.
        """
        if not self.data:
            return pd.DataFrame(columns=[
                "candle_time", "price_level", "bid_vol", "ask_vol", "delta", "total_vol"
            ])
        
        keys = list(self.data.keys())
        values = list(self.data.values())
        
        candle_ms_arr = np.array([k[0] for k in keys], dtype="int64")
        price_arr     = np.array([k[1] for k in keys], dtype="float64")
        bid_arr       = np.array([v[0] for v in values], dtype="float64")
        ask_arr       = np.array([v[1] for v in values], dtype="float64")
        
        df = pd.DataFrame({
            "candle_time":  pd.to_datetime(candle_ms_arr, unit="ms", utc=True),
            "price_level":  price_arr,
            "bid_vol":      bid_arr,
            "ask_vol":      ask_arr,
            "delta":        ask_arr - bid_arr,       # δ = ask - bid (давление покупателей)
            "total_vol":    bid_arr + ask_arr,        # суммарный объём на уровне
        })
        
        # Сортируем: сначала по времени свечи, потом по цене (для читаемости)
        df = df.sort_values(["candle_time", "price_level"]).reset_index(drop=True)
        
        return df
    
    def clear(self) -> None:
        """Очищаем память аккумулятора после записи на диск."""
        self.data.clear()
        self.total_trades = 0
    
    def memory_estimate_mb(self) -> float:
        """
        Грубая оценка памяти аккумулятора.
        Каждый ключ: 2 float64 + overhead ≈ 200 bytes
        """
        return len(self.data) * 200 / 1_048_576


# ──────────────────────────────────────────────────────────────────────
#  ФУНКЦИЯ ЗАПИСИ В PARQUET (append mode)
# ──────────────────────────────────────────────────────────────────────

def append_to_parquet(df: pd.DataFrame, output_path: Path, writer_state: dict) -> None:
    """
    Добавляет DataFrame в parquet файл.
    
    Использует PyArrow ParquetWriter для эффективного append.
    Первый вызов создаёт файл, последующие — добавляют row groups.
    
    Параметры:
        df:           данные для записи
        output_path:  путь к выходному файлу
        writer_state: dict с полем 'writer' (сохраняем между вызовами)
    """
    if df.empty:
        print("    ⚠ DataFrame пустой, пропускаем запись.")
        return
    
    # Конвертируем в PyArrow Table с нашей схемой
    table = pa.Table.from_pandas(df, schema=SCHEMA, preserve_index=False)
    
    if writer_state["writer"] is None:
        # Первый вызов — создаём файл и writer
        # compression='snappy' — хороший баланс скорость/размер
        # row_group_size — количество строк в одном row group (для эффективного чтения)
        writer_state["writer"] = pq.ParquetWriter(
            str(output_path),
            schema=SCHEMA,
            compression="snappy",
        )
        print(f"    📁 Создан файл: {output_path}")
    
    writer_state["writer"].write_table(table, row_group_size=100_000)
    print(f"    ✅ Записано {len(df):,} строк footprint → {output_path.name}")


# ──────────────────────────────────────────────────────────────────────
#  ГЛАВНАЯ ФУНКЦИЯ
# ──────────────────────────────────────────────────────────────────────

def build_footprint(
    data_dir: Path = DATA_DIR,
    output_file: Path = OUTPUT_FILE,
    batch_size: int = BATCH_SIZE,
) -> None:
    """
    Основной pipeline построения футпринта.
    
    Стратегия управления памятью:
        - Читаем каждый месячный файл батчами по batch_size строк
        - Аккумулируем в FootprintAccumulator (dict в RAM)
        - После каждого файла → flush в parquet → clear аккумулятор
        
    Это значит, в RAM одновременно находится:
        - 1 батч сырых данных (batch_size × ~40 bytes ≈ 20 MB)
        - Аккумулятор за 1 месяц (~500k уникальных ключей × 200 bytes ≈ 100 MB)
    
    Итого: ~120-200 MB RAM — вместо 1.2 GB для одного загруженного файла.
    """
    
    print("=" * 70)
    print("   FOOTPRINT BUILDER v1.0 — BTCUSDT 1H")
    print("=" * 70)
    
    # Ищем все исходные файлы, сортируем по дате (хронологически)
    files = sorted(glob.glob(str(data_dir / FILE_PATTERN)))
    
    if not files:
        print(f"❌ Файлы не найдены по паттерну: {data_dir / FILE_PATTERN}")
        return
    
    print(f"📂 Найдено файлов: {len(files)}")
    print(f"📊 Таймфрейм: {TIMEFRAME} | Тик: ${10**(-TICK_DECIMALS):.1f}")
    print(f"💾 Батч: {batch_size:,} строк | Выход: {output_file}")
    print()
    
    # Удаляем старый output если существует
    if output_file.exists():
        output_file.unlink()
        print(f"🗑 Удалён старый файл: {output_file}")
    
    # Состояние ParquetWriter (передаём по ссылке через dict)
    writer_state = {"writer": None}
    
    # Глобальная статистика
    total_trades_processed = 0
    total_rows_written = 0
    total_start_time = time.time()
    
    # ── Итерация по файлам ────────────────────────────────────────
    for file_idx, filepath in enumerate(files):
        filename = Path(filepath).name
        file_start = time.time()
        
        print(f"[{file_idx+1:03d}/{len(files):03d}] 📄 {filename}")
        
        # Создаём аккумулятор для текущего файла
        # После flush — очищаем, GC подберёт память
        acc = FootprintAccumulator()
        
        # ── Батчевое чтение файла ──────────────────────────────────
        # pyarrow.parquet.read_table → ParquetFile → iter_batches
        # это самый эффективный способ читать parquet батчами
        
        parquet_file = pq.ParquetFile(filepath)
        
        # Считаем только нужные колонки — экономим RAM
        columns_needed = ["transact_time", "price", "quantity", "is_buyer_maker"]
        
        batch_count = 0
        file_trades = 0
        
        for batch in parquet_file.iter_batches(
            batch_size=batch_size,
            columns=columns_needed,
        ):
            # Конвертируем PyArrow RecordBatch → pandas DataFrame
            df_batch = batch.to_pandas()
            
            # Обрабатываем батч
            acc.process_batch(df_batch)
            
            batch_count += 1
            file_trades += len(df_batch)
            
            # Освобождаем батч явно
            del df_batch
            
            print(f"    Батч {batch_count}: обработано {file_trades:,} сделок "
                  f"| Акк. ключей: {len(acc.data):,} "
                  f"| RAM ~{acc.memory_estimate_mb():.1f} MB", end="\r")
        
        print()  # Новая строка после \r
        
        # ── Flush аккумулятора в файл ──────────────────────────────
        df_footprint = acc.to_dataframe()
        
        # Применяем фильтр минимального объёма (если задан)
        if MIN_VOLUME_THRESHOLD > 0:
            before = len(df_footprint)
            df_footprint = df_footprint[
                df_footprint["total_vol"] >= MIN_VOLUME_THRESHOLD
            ]
            filtered = before - len(df_footprint)
            if filtered > 0:
                print(f"    🔍 Отфильтровано {filtered:,} малообъёмных уровней")
        
        append_to_parquet(df_footprint, output_file, writer_state)
        
        total_trades_processed += file_trades
        total_rows_written += len(df_footprint)
        
        elapsed = time.time() - file_start
        speed = file_trades / elapsed / 1000
        print(f"    ⏱ {elapsed:.1f}s | Скорость: {speed:.0f}k сделок/сек")
        print()
        
        # Явно очищаем — помогаем GC
        acc.clear()
        del acc, df_footprint
    
    # ── Закрываем writer ───────────────────────────────────────────
    if writer_state["writer"] is not None:
        writer_state["writer"].close()
        print("📝 ParquetWriter закрыт.")
    
    # ── Итоговая статистика ────────────────────────────────────────
    total_elapsed = time.time() - total_start_time
    output_size_mb = output_file.stat().st_size / 1_048_576 if output_file.exists() else 0
    
    print()
    print("=" * 70)
    print("   ✅ ПОСТРОЕНИЕ ФУТПРИНТА ЗАВЕРШЕНО")
    print("=" * 70)
    print(f"   Сделок обработано:    {total_trades_processed:>15,}")
    print(f"   Строк footprint:      {total_rows_written:>15,}")
    print(f"   Общее время:          {total_elapsed:>14.1f} s")
    print(f"   Средняя скорость:     {total_trades_processed/total_elapsed/1000:>12.0f} k/s")
    print(f"   Размер файла:         {output_size_mb:>14.1f} MB")
    print(f"   Файл сохранён:        {output_file.resolve()}")
    print("=" * 70)


# ──────────────────────────────────────────────────────────────────────
#  УТИЛИТА: ПРОСМОТР РЕЗУЛЬТАТА
# ──────────────────────────────────────────────────────────────────────

def inspect_footprint(filepath: Path = OUTPUT_FILE, n_candles: int = 3) -> None:
    """
    Читает готовый футпринт и показывает первые N свечей.
    
    Для каждой свечи выводит:
      - все ценовые уровни
      - bid/ask объёмы
      - дельту (давление покупателей/продавцов)
    """
    print(f"\n📊 Инспекция футпринта: {filepath}")
    
    df = pd.read_parquet(filepath)
    
    print(f"Всего строк: {len(df):,}")
    print(f"Временной диапазон: {df['candle_time'].min()} → {df['candle_time'].max()}")
    print(f"Уникальных свечей: {df['candle_time'].nunique():,}")
    print()
    
    # Показываем первые n_candles свечей
    first_candles = df["candle_time"].unique()[:n_candles]
    
    for candle_time in first_candles:
        candle_data = df[df["candle_time"] == candle_time].sort_values(
            "price_level", ascending=False
        )
        
        total_bid = candle_data["bid_vol"].sum()
        total_ask = candle_data["ask_vol"].sum()
        total_delta = total_ask - total_bid
        
        print(f"🕯 Свеча: {candle_time}  |  "
              f"Уровней: {len(candle_data)}  |  "
              f"BID: {total_bid:.3f}  ASK: {total_ask:.3f}  "
              f"Δ: {total_delta:+.3f}")
        
        # Топ 5 уровней по объёму
        top = candle_data.nlargest(5, "total_vol")
        for _, row in top.iterrows():
            bar_ask = "█" * min(int(row["ask_vol"] / max(row["total_vol"], 1e-9) * 20), 20)
            bar_bid = "█" * min(int(row["bid_vol"] / max(row["total_vol"], 1e-9) * 20), 20)
            print(f"   ${row['price_level']:>10.1f}  "
                  f"ASK {bar_ask:<20} {row['ask_vol']:>8.3f}  |  "
                  f"{row['bid_vol']:>8.3f} {bar_bid} BID  "
                  f"Δ {row['delta']:>+8.3f}")
        print()


# ──────────────────────────────────────────────────────────────────────
#  ТОЧКА ВХОДА
# ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "inspect":
        # Режим инспекции уже готового файла
        inspect_footprint()
    else:
        # Режим построения
        build_footprint(
            data_dir=DATA_DIR,
            output_file=OUTPUT_FILE,
            batch_size=BATCH_SIZE,
        )
        
        # После построения — показываем срез результата
        if OUTPUT_FILE.exists():
            inspect_footprint()
