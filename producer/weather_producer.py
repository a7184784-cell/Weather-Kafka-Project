import os
import sys
import json
import time
import datetime

# استيراد Producer الخاص بكافكا
from kafka import KafkaProducer

# الخطأ الذي يظهر عندما لا يستطيع الاتصال بأي Broker
from kafka.errors import NoBrokersAvailable


# =====================================================
# إضافة مجلد config إلى مسار البحث حتى نستطيع استيراد config.py
# =====================================================
sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "config")
    )
)

# =====================================================
# إضافة مجلد utils إلى مسار البحث
# =====================================================
sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "utils")
    )
)

# استيراد ملف الإعدادات
import config

# استيراد الدالة التي تجلب أسعار الصرف من الـ API
import utils


# =====================================================
# إنشاء Kafka Producer
# =====================================================

def create_producer():

    # نستمر بالمحاولة حتى يشتغل Kafka
    while True:

        try:

            # إنشاء Producer
            producer = KafkaProducer(

                # عنوان أو عناوين الـ Brokers
                bootstrap_servers=config.BROKER_ADDRESS,

                # تحويل البيانات من Dictionary إلى JSON
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),

                # تحويل الـ Key إلى Bytes
                key_serializer=lambda k: k.encode("utf-8"),

                # لا يعتبر الرسالة ناجحة إلا إذا وافقت جميع الـ Replicas
                acks="all",

                # إذا فشل الإرسال يعيد المحاولة 5 مرات
                retries=5,

                # ينتظر 20ms قبل الإرسال لتجميع أكثر من رسالة
                linger_ms=20,

                # أقصى مدة انتظار لرد السيرفر
                request_timeout_ms=30000

            )

            print(" Connected to Kafka.")

            return producer

        # إذا لم يكن Kafka شغال
        except NoBrokersAvailable:

            print(" Kafka is not available... retrying in 5 seconds.")

            time.sleep(5)


# =====================================================
# إنشاء الاتصال مرة واحدة فقط
# =====================================================

producer = create_producer()

print("=" * 60)
print("Exchange Rate Producer Started")
print("=" * 60)


# =====================================================
# الحلقة الرئيسية
# =====================================================

while True:

    try:

        # استدعاء API لجلب أسعار الصرف
        data = utils.get_exchange(

            config.API_KEY,

            "USD"       # العملة الأساسية

        )

        # إذا لم يرجع API بيانات
        if data is None:

            print(" API returned no data.")

            time.sleep(60)

            continue

        # الوقت الحالي UTC
        now = datetime.datetime.utcnow()

        # إضافته داخل الرسالة
        data["ts_utc"] = now.isoformat()

        # =================================================
        # طباعة البيانات للتأكد منها
        # =================================================

        print("\n===================================")

        print("Base:", data["base"])

        print("YER :", data["conversion_rates"]["YER"])

        print("SAR :", data["conversion_rates"]["SAR"])

        print("Time:", data["ts_utc"])

        print("===================================\n")


        # =================================================
        # إرسال الرسالة إلى Kafka
        # =================================================

        future = producer.send(

            # اسم الـ Topic
            topic=config.TOPIC_NAME,

            # مفتاح الرسالة
            key="exchange",

            # البيانات نفسها
            value=data

        )

        # انتظار تأكيد نجاح الإرسال
        future.get(timeout=10)

        print(" Message sent successfully.\n")

    except Exception as e:

        print(f" Error : {e}")

    # الانتظار دقيقة كاملة قبل جلب سعر جديد
    time.sleep(60)