# MicroFarm

Хмарна IoT-система вирощування мікрогріну: вузол на ESP32 (MicroPython), бекенд на AWS Lambda, локальний стенд для перевірки без AWS.

## Швидкий запуск із Wokwi

1. Встановити Python 3.12 і залежності: `pip install -r requirements-dev.txt`.
2. Запустити стенд: `python scripts/local_stand.py`. Він сам підключається до `broker.hivemq.com`; без інтернету працює режим `--local`.
3. Відкрити <https://wokwi.com/projects/new/micropython-esp32>, перенести туди `main.py`, `app.py` і `diagram.json` з каталогу `wokwi/` (порядок дій описано в `wokwi/README.md`) і натиснути Start.
4. Відкрити панель <http://127.0.0.1:8080>.
5. За бажанням надіслати фото: `python scripts/camera_sim.py --kind mold` (`healthy`, `dry` або `mold`). Брокер скрипт знаходить сам.

Докладніше: [wokwi/README.md](wokwi/README.md). Публічний брокер бачать усі, тому справжніх даних у ньому бути не повинно.

## Структура

| Каталог | Вміст |
|---|---|
| `wokwi/` | прошивка і схема симулятора |
| `src/microfarm/` | бекенд: перевірка даних, команди, сховище, REST, CV |
| `infra/` | AWS SAM: IoT Core, Lambda, API Gateway, DynamoDB, S3, Cognito, CloudWatch |
| `scripts/` | стенд, брокер, камера, вимірювання, резервна копія, реєстрація пристрою |
| `tests/` | модульні, наскрізні, негативні та контрактні тести |
| `docs/` | OpenAPI, ADR, результати вимірювань |

## Тести і вимірювання

```
pytest -q
python scripts/capacity.py
python scripts/measure.py latency      # public | offline | backlog | load | images | restore
```

Числа, на які посилається записка, зберігаються в `docs/results/*.json`. Повторні вимірювання записуються в `docs/results/rerun/`, з параметром `--save` вони замінюють основні.

Копія таблиці DynamoDB у файл і відновлення з нього (потрібен доступ до AWS): `python scripts/backup.py dump <таблиця> copy.jsonl` і `python scripts/backup.py load <таблиця> copy.jsonl`.

## Розгортання в AWS

```
aws ssm put-parameter --name /microfarm/master-key --type SecureString --value <секрет>
aws iot describe-endpoint --endpoint-type iot:Data-ATS
sam build -t infra/template.yaml --use-container
sam deploy --guided --stack-name microfarm-dev --capabilities CAPABILITY_IAM
python scripts/provision_device.py shelf-001 <cognito sub> --stage dev
```

Далі у `app.py` встановити `MODE = "AWS"`, адресу endpoint і покласти поруч `ca.pem`, `cert.pem`, `key.pem`. `DEVICE_KEY` обчислює `microfarm.model.device_key(<секрет>, <device_id>)`. Прибирання: `sam delete`; таблиця Telemetry та непорожній бакет видаляються окремо.

**Стан:** шаблон перевірено `cfn-lint`, у реальному обліковому записі він ще не розгортався.
