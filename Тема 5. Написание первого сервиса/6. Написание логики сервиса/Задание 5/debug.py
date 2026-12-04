import json
import redis

# Подключение к Redis
client = redis.StrictRedis(
    host="c-c9qjhf4uimga8imabeos.rw.mdb.yandexcloud.net",
    port=6380,
    password=r"ycIm~`AU1\D(Vc|&Z8{}mrq0MCQgfX\<CCJB",
    ssl=True,
    ssl_ca_certs=r"E:\RootCA.pem"
)

# Получаем ID ресторана из сообщения
restaurant_id = "ebfa4c9b8dadfc1da37ab58d"  # из первого сообщения

# Читаем данные ресторана
data = client.get(restaurant_id)
if data:
    restaurant = json.loads(data.decode("utf-8"))
    print("Структура ресторана:")
    print(json.dumps(restaurant, indent=2, ensure_ascii=False))
else:
    print("Ресторан не найден")