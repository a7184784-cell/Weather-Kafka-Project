import requests

def get_exchange(api_key, base="USD"):
    """جلب أسعار الصرف من exchangerate-api"""
    url = f"https://v6.exchangerate-api.com/v6/{api_key}/latest/{base}"
    try:
        response = requests.get(url)
        if response.status_code == 200: # اذا تم الارسال بنجاح
            data = response.json() # تحويل البيانات الى json
            return {
                "base": data["base_code"], # العملة الاساسية
                "conversion_rates": {
                    "YER": data["conversion_rates"].get("YER"),
                    "SAR": data["conversion_rates"].get("SAR")
                },
                "source": "exchangerate-api"
            }
        else:
            print("Failed to fetch exchange rates:", response.status_code)
            return None
    except Exception as e:
        print("Error fetching exchange rates:", e)
        return None
