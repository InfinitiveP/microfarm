import colorsys
import io

MODEL_VERSION = "hsv-rules-1.0"


def analyze(jpeg: bytes) -> dict:
    from PIL import Image
    img = Image.open(io.BytesIO(jpeg)).convert("RGB").resize((64, 64))
    green = yellow = white = 0
    data = img.tobytes()
    for i in range(0, len(data), 3):
        h, s, v = colorsys.rgb_to_hsv(*(c / 255 for c in data[i:i + 3]))
        if s < 0.18 and v > 0.62:
            white += 1
        elif s > 0.25 and v > 0.2:
            green += 0.20 <= h <= 0.45
            yellow += 0.11 <= h < 0.20
    total = 64 * 64
    mold, dry = white / total, yellow / max(green + yellow, 1)
    if mold > 0.06:
        label, score = "mold", min(0.99, 0.5 + mold * 3)
    elif dry > 0.5 or green / total < 0.05:
        label, score = "dry", min(0.99, 0.5 + abs(dry - 0.5))
    else:
        label, score = "healthy", min(0.99, 0.5 + (0.5 - dry))
    return {"predicted_class": label, "confidence": round(score, 2),
            "model_version": MODEL_VERSION}
