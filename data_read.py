
import pandas as pd

# Путь к вашему файлу (замените на свой)
file_path = 'BTCUSDT-agg-2025-09.parquet'

try:
    # Чтение parquet файла
    df = pd.read_parquet(file_path, engine='pyarrow')

    # 1. Вывод первых 10 строк
    print("--- Первые 10 строк таблицы ---")
    print(df.head(10))

    # 2. Общая информация о колонках и типах данных
    print("\n--- Информация о структуре данных ---")
    print(df.info())

    # 3. Статистика (если в ленте есть числовые данные, например price и size)
    print("\n--- Статистическое описание ---")
    print(df.describe())

except Exception as e:
    print(f"Ошибка при чтении файла: {e}")
