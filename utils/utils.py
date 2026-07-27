import requests


def get_weather(api_key, city):
    """
    Fetch weather data from OpenWeatherMap API
    """

    url = (
        f"https://api.openweathermap.org/data/2.5/weather"
        f"?q={city}&appid={api_key}&units=metric"
    )

    try:

        response = requests.get(url)

        if response.status_code == 200:

            data = response.json()

            return {

                "city": data["name"],

                "temperature": data["main"]["temp"],

                "humidity": data["main"]["humidity"],

                "pressure": data["main"]["pressure"],

                "wind_speed": data["wind"]["speed"],

                "description": data["weather"][0]["description"],

                "source": "OpenWeatherMap"

            }

        else:

            print("Failed to fetch weather data:", response.status_code)

            return None

    except Exception as e:

        print("Error fetching weather data:", e)

        return None