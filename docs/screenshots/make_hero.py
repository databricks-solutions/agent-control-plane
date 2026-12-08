"""Build the README hero image: app screenshots stacked as cascading layers.

    python docs/screenshots/make_hero.py            # uses the gallery screenshots below
    python docs/screenshots/make_hero.py a.png b.png c.png -o docs/screenshots/hero.png

Inputs are listed back → front (the last one is fully visible). Each layer gets rounded
corners, a hairline border and a soft shadow; the canvas is transparent so the image
works on GitHub's light and dark themes. Requires Pillow.

To refresh: replace the PNGs in this folder with new full-page screenshots (any size,
same names), then rerun this script.
"""
import argparse
from pathlib import Path

from PIL import Image, ImageDraw, ImageFilter

HERE = Path(__file__).resolve().parent
DEFAULT_LAYERS = [  # back → front
    HERE / "unity-gateway-usage.png",
    HERE / "overview-by-gateway-service.png",
    HERE / "overview-cost.png",
]

CARD_WIDTH = 1180          # px, each layer
STEP_X, STEP_Y = 0.19, 0.30  # offset between layers, as a share of card width / height
RADIUS = 16
SHADOW_BLUR, SHADOW_OFFSET, SHADOW_ALPHA = 22, 14, 70
BORDER = (220, 224, 226, 255)   # brand grayLines
MARGIN = 40


def _card(path: Path, width: int) -> Image.Image:
    img = Image.open(path).convert("RGBA")
    img = img.resize((width, round(img.height * width / img.width)), Image.LANCZOS)
    mask = Image.new("L", img.size, 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, img.width - 1, img.height - 1), RADIUS, fill=255)
    card = Image.new("RGBA", img.size, (0, 0, 0, 0))
    card.paste(img, (0, 0), mask)
    ImageDraw.Draw(card).rounded_rectangle((0, 0, img.width - 1, img.height - 1), RADIUS, outline=BORDER, width=2)
    return card


def build(layers, out: Path, width: int = CARD_WIDTH) -> None:
    cards = [_card(p, width) for p in layers]
    h = max(c.height for c in cards)
    dx, dy = round(width * STEP_X), round(h * STEP_Y)
    n = len(cards)
    canvas_w = width + dx * (n - 1) + 2 * MARGIN
    canvas_h = h + dy * (n - 1) + 2 * MARGIN + SHADOW_OFFSET
    canvas = Image.new("RGBA", (canvas_w, canvas_h), (0, 0, 0, 0))
    for i, card in enumerate(cards):
        x, y = MARGIN + i * dx, MARGIN + i * dy
        shadow = Image.new("RGBA", canvas.size, (0, 0, 0, 0))
        ImageDraw.Draw(shadow).rounded_rectangle(
            (x, y + SHADOW_OFFSET, x + card.width, y + card.height + SHADOW_OFFSET), RADIUS,
            fill=(16, 32, 40, SHADOW_ALPHA))
        canvas = Image.alpha_composite(canvas, shadow.filter(ImageFilter.GaussianBlur(SHADOW_BLUR)))
        canvas.alpha_composite(card, (x, y))
    canvas.save(out, optimize=True)
    print(f"wrote {out} ({canvas.width}×{canvas.height}, {out.stat().st_size // 1024} KB)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("layers", nargs="*", type=Path, help="screenshots, back → front")
    ap.add_argument("-o", "--out", type=Path, default=HERE / "hero.png")
    ap.add_argument("--width", type=int, default=CARD_WIDTH)
    a = ap.parse_args()
    build(a.layers or DEFAULT_LAYERS, a.out, a.width)
