import json
from typing import Dict, List
import redis


class RedisClient:
    def __init__(self, host: str, port: int, password: str, cert_path: str) -> None:
        self._client = redis.StrictRedis(
            host=host,
            port=port,
            password=password,
            ssl=True,
            ssl_ca_certs=cert_path
        )

    # ==================== БАЗОВЫЕ МЕТОДЫ ====================

    def set(self, k: str, v: Dict) -> None:
        """Записывает словарь в Redis по ключу (JSON-сериализация)."""
        self._client.set(k, json.dumps(v, ensure_ascii=False))

    def get(self, k: str) -> Dict:
        """Читает словарь из Redis по ключу. Возвращает {} если ключа нет или данные не JSON."""
        result = self._client.get(k)
        if not result:
            return {}
        try:
            return json.loads(result.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            # Если данные не в формате JSON — возвращаем как строку
            return {"_raw": result.decode("utf-8", errors="replace")}

    def delete(self, k: str) -> int:
        """Удаляет ключ. Возвращает 1, если ключ существовал, иначе 0."""
        return self._client.delete(k)

    def keys(self, pattern: str = "*") -> list:
        """Возвращает список ключей, соответствующих паттерну (через SCAN)."""
        return [key.decode("utf-8") for key in self._client.scan_iter(match=pattern)]

    # ==================== ДОПОЛНИТЕЛЬНЫЕ МЕТОДЫ ====================

    def exists(self, k: str) -> bool:
        """Проверяет существование ключа."""
        return bool(self._client.exists(k))

    def get_all_by_prefix(self, prefix: str) -> Dict[str, Dict]:
        """Получает все значения ключей с определённым префиксом.

        Пример: get_all_by_prefix("product:") → {"product:1": {...}, "product:2": {...}}
        """
        keys = self.keys(f"{prefix}*")
        return {key: self.get(key) for key in keys}

    def set_batch(self, items: Dict[str, Dict]) -> None:
        """Массовая запись через pipeline (быстрее, чем по одному)."""
        pipe = self._client.pipeline()
        for k, v in items.items():
            pipe.set(k, json.dumps(v, ensure_ascii=False))
        pipe.execute()

    def delete_batch(self, keys: List[str]) -> int:
        """Массовое удаление ключей. Возвращает количество удалённых."""
        if not keys:
            return 0
        return self._client.delete(*keys)

    def count(self, pattern: str = "*") -> int:
        """Возвращает количество ключей по паттерну."""
        return len(self.keys(pattern))


# ============================================================
# === ТЕСТОВЫЙ БЛОК (базовые методы) ===
# ============================================================
def test_basic_methods():
    """Тест базовых методов set/get/delete/keys."""
    print("=" * 60)
    print("ТЕСТ 1: Базовые методы (set/get/delete/keys)")
    print("=" * 60)

    client = RedisClient(
        host="c-c9qjhf4uimga8imabeos.rw.mdb.yandexcloud.net",
        port=6380,
        password=r"ycIm~`AU1\D(Vc|&Z8{}mrq0MCQgfX\<CCJB",
        cert_path=r"E:\RootCA.pem",
    )

    # 1. Печатаем ключи ДО
    print("\n1. Ключи до:", client.keys("test:*"))

    # 2. Запись
    client.set("test:user:1", {"name": "Иван", "age": 30})
    print("2. Записано: test:user:1")

    # 3. Чтение
    data = client.get("test:user:1")
    print("3. Прочитано:", data)

    # 4. Печатаем ключи ПОСЛЕ записи
    print("4. Ключи после записи:", client.keys("test:*"))

    # 5. Удаление
    deleted = client.delete("test:user:1")
    print("5. Удалено (1=был, 0=не было):", deleted)

    # 6. Проверяем, что ключ исчез
    print("6. Прочитано после удаления:", client.get("test:user:1"))

    # 7. Все оставшиеся ключи
    print("7. Все ключи после удаления:", client.keys("*"))


# ============================================================
# === ИССЛЕДОВАНИЕ ДАННЫХ В REDIS ===
# ============================================================
def explore_redis():
    """Исследует содержимое Redis — какие данные уже есть."""
    print("\n" + "=" * 60)
    print("ТЕСТ 2: Исследование данных в Redis")
    print("=" * 60)

    client = RedisClient(
        host="c-c9qjhf4uimga8imabeos.rw.mdb.yandexcloud.net",
        port=6380,
        password=r"ycIm~`AU1\D(Vc|&Z8{}mrq0MCQgfX\<CCJB",
        cert_path=r"E:\RootCA.pem",
    )

    # Получаем все ключи
    all_keys = client.keys("*")
    print(f"\n📊 Всего ключей в Redis: {len(all_keys)}")

    # Смотрим первые 10 ключей и их содержимое
    print("\n" + "-" * 60)
    print("Содержимое первых 10 ключей:")
    print("-" * 60)

    for key in all_keys[:10]:
        data = client.get(key)
        print(f"\n🔑 Ключ: '{key}'")
        if data:
            print(f"   Данные: {data}")
            if isinstance(data, dict):
                print(f"   Поля: {list(data.keys())}")
        else:
            print("   (пусто или не JSON)")

    # Проверяем специальные ключи
    print("\n" + "-" * 60)
    print("Специальные ключи (foo, name, пустой):")
    print("-" * 60)
    for special_key in ["foo", "name", ""]:
        data = client.get(special_key)
        print(f"🔑 '{special_key}' → {data}")


# ============================================================
# === ТЕСТ ДОПОЛНИТЕЛЬНЫХ МЕТОДОВ ===
# ============================================================
def test_extended_methods():
    """Тест новых методов: exists, get_all_by_prefix, set_batch, delete_batch, count."""
    print("\n" + "=" * 60)
    print("ТЕСТ 3: Дополнительные методы")
    print("=" * 60)

    client = RedisClient(
        host="c-c9qjhf4uimga8imabeos.rw.mdb.yandexcloud.net",
        port=6380,
        password=r"ycIm~`AU1\D(Vc|&Z8{}mrq0MCQgfX\<CCJB",
        cert_path=r"E:\RootCA.pem",
    )

    # --- exists ---
    print("\n1. exists():")
    client.set("test:product:1", {"name": "Ноутбук", "price": 50000})
    print(f"   test:product:1 существует? {client.exists('test:product:1')}")
    print(f"   test:product:999 существует? {client.exists('test:product:999')}")

    # --- set_batch ---
    print("\n2. set_batch() — массовая запись:")
    products = {
        "test:product:2": {"name": "Мышка", "price": 1500},
        "test:product:3": {"name": "Клавиатура", "price": 3000},
        "test:product:4": {"name": "Монитор", "price": 25000},
    }
    client.set_batch(products)
    print(f"   Записано 3 товара")

    # --- get_all_by_prefix ---
    print("\n3. get_all_by_prefix('test:product:'):")
    all_products = client.get_all_by_prefix("test:product:")
    for key, value in all_products.items():
        print(f"   {key} → {value}")

    # --- count ---
    print("\n4. count():")
    print(f"   Количество 'test:product:*': {client.count('test:product:*')}")
    print(f"   Количество всех ключей '*': {client.count('*')}")

    # --- delete_batch ---
    print("\n5. delete_batch() — массовое удаление:")
    keys_to_delete = ["test:product:2", "test:product:3", "test:product:4"]
    deleted_count = client.delete_batch(keys_to_delete)
    print(f"   Удалено ключей: {deleted_count}")
    print(f"   Осталось test:product:*: {client.count('test:product:*')}")

    # Финальная очистка
    client.delete("test:product:1")
    print("\n✅ Тест дополнительных методов завершён, тестовые данные удалены.")


# ============================================================
# === ТОЧКА ВХОДА ===
# ============================================================
if __name__ == "__main__":
    # Раскомментируйте нужные блоки:

    test_basic_methods()        # Тест базовых методов (ваш оригинальный код)
    explore_redis()             # Исследование данных в Redis
    test_extended_methods()     # Тест новых методов
