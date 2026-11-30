import os
from threading import Thread

from flask import Flask

app = Flask('')


@app.route('/')
def home():
    return "Server is running!"


def run():
    # Render กำหนดพอร์ตผ่านตัวแปร PORT (ไม่ตั้ง = 8080)
    app.run(host='0.0.0.0', port=int(os.environ.get("PORT", 8080)))


def server_on():
    # daemon=True เพื่อให้โปรแกรมปิดได้ทันทีเมื่อบอทปิด (ไม่ค้างรอเว็บเซิร์ฟเวอร์)
    t = Thread(target=run, daemon=True)
    t.start()
