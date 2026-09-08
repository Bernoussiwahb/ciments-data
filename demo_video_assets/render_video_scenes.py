from __future__ import annotations

from pathlib import Path
from textwrap import wrap

from PIL import Image, ImageDraw, ImageFilter, ImageFont, ImageOps


ROOT = Path(__file__).resolve().parent
SCENES = ROOT / "scenes"
SCENES.mkdir(parents=True, exist_ok=True)

WIDTH, HEIGHT = 1920, 1080
NAVY = "#071426"
BLUE = "#0B63CE"
CYAN = "#16B8D4"
WHITE = "#F7FAFC"
MUTED = "#B9C8DA"
GREEN = "#20C997"
ORANGE = "#FFB020"
RED = "#FF5A67"


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    filename = "seguisb.ttf" if bold else "segoeui.ttf"
    path = Path("C:/Windows/Fonts") / filename
    return ImageFont.truetype(str(path), size=size)


def background() -> Image.Image:
    image = Image.new("RGB", (WIDTH, HEIGHT), NAVY)
    draw = ImageDraw.Draw(image)
    for y in range(HEIGHT):
        ratio = y / HEIGHT
        color = (
            int(7 + 8 * ratio),
            int(20 + 18 * ratio),
            int(38 + 28 * ratio),
        )
        draw.line((0, y, WIDTH, y), fill=color)
    draw.ellipse((1420, -360, 2240, 460), fill="#0B3157")
    draw.ellipse((-420, 760, 500, 1680), fill="#092C4E")
    return image.filter(ImageFilter.GaussianBlur(12))


def rounded_rectangle(
    base: Image.Image,
    box: tuple[int, int, int, int],
    fill: str,
    radius: int = 24,
    outline: str | None = None,
    width: int = 1,
) -> None:
    ImageDraw.Draw(base).rounded_rectangle(
        box, radius=radius, fill=fill, outline=outline, width=width
    )


def centered(draw: ImageDraw.ImageDraw, xy: tuple[int, int], text: str, text_font, fill: str) -> None:
    x, y = xy
    box = draw.textbbox((0, 0), text, font=text_font)
    draw.text((x - (box[2] - box[0]) / 2, y), text, font=text_font, fill=fill)


def header(image: Image.Image, step: str, title: str, subtitle: str) -> None:
    draw = ImageDraw.Draw(image)
    rounded_rectangle(image, (66, 44, 246, 98), BLUE, 27)
    centered(draw, (156, 55), step, font(24, True), WHITE)
    draw.text((282, 38), title, font=font(42, True), fill=WHITE)
    draw.text((284, 92), subtitle, font=font(23), fill=MUTED)


def footer(image: Image.Image, text: str) -> None:
    draw = ImageDraw.Draw(image)
    draw.line((70, 1025, 1850, 1025), fill="#29445F", width=2)
    draw.text((74, 1038), text, font=font(20), fill=MUTED)
    draw.text((1615, 1038), "Projet académique", font=font(20, True), fill=CYAN)


def save_scene(image: Image.Image, index: int, name: str) -> str:
    path = SCENES / f"scene_{index:02d}_{name}.png"
    image.save(path, optimize=True)
    return path.name


def title_scene() -> str:
    image = background()
    draw = ImageDraw.Draw(image)
    rounded_rectangle(image, (735, 180, 1185, 242), BLUE, 31)
    centered(draw, (960, 193), "DÉMONSTRATION COMPLÈTE", font(27, True), WHITE)
    centered(draw, (960, 325), "Plateforme Big Data", font(76, True), WHITE)
    centered(draw, (960, 420), "industrielle", font(76, True), CYAN)
    centered(
        draw,
        (960, 555),
        "Ingestion • Traitement distribué • Lakehouse • Dashboard • Alertes",
        font(30),
        MUTED,
    )
    rounded_rectangle(image, (475, 695, 1445, 840), "#102943", 30, "#245172", 2)
    centered(draw, (960, 726), "Prototype local conteneurisé", font(34, True), WHITE)
    centered(
        draw,
        (960, 785),
        "Données exclusivement synthétiques — aucune donnée industrielle réelle",
        font(24),
        MUTED,
    )
    footer(image, "Architecture reproductible avec Docker Compose")
    return save_scene(image, 0, "introduction")


def arrow(draw: ImageDraw.ImageDraw, start: tuple[int, int], end: tuple[int, int]) -> None:
    draw.line((*start, *end), fill=CYAN, width=7)
    ex, ey = end
    draw.polygon([(ex, ey), (ex - 18, ey - 12), (ex - 18, ey + 12)], fill=CYAN)


def architecture_scene() -> str:
    image = background()
    draw = ImageDraw.Draw(image)
    header(image, "01 / 09", "Architecture de bout en bout", "Deux chemins complémentaires : batch et temps réel")

    boxes = [
        (85, 280, 350, 455, "Données\nsynthétiques", "Python"),
        (420, 280, 685, 455, "Transport\nd'événements", "Apache Kafka"),
        (755, 280, 1020, 455, "Traitement\ndistribué", "Apache Spark"),
        (1090, 280, 1355, 455, "Data Lake\nmédaillon", "HDFS / Parquet"),
        (1425, 280, 1690, 455, "Pilotage\nindustriel", "Streamlit"),
    ]
    for x1, y1, x2, y2, label, tech in boxes:
        rounded_rectangle(image, (x1, y1, x2, y2), "#102943", 28, "#2E5877", 2)
        for line_index, line in enumerate(label.splitlines()):
            centered(draw, ((x1 + x2) // 2, y1 + 34 + line_index * 38), line, font(28, True), WHITE)
        centered(draw, ((x1 + x2) // 2, y2 - 48), tech, font(22), CYAN)
    for left, right in zip(boxes, boxes[1:]):
        arrow(draw, (left[2] + 13, 368), (right[0] - 13, 368))

    rounded_rectangle(image, (755, 625, 1075, 790), "#311E2B", 28, RED, 2)
    centered(draw, (915, 660), "Détection d'alertes", font(29, True), WHITE)
    centered(draw, (915, 712), "Seuils configurables", font(22), MUTED)
    rounded_rectangle(image, (1170, 625, 1490, 790), "#102943", 28, CYAN, 2)
    centered(draw, (1330, 660), "Notifications", font(29, True), WHITE)
    centered(draw, (1330, 712), "API • SQLite • SMTP", font(22), MUTED)
    rounded_rectangle(image, (1585, 625, 1830, 790), "#102943", 28, GREEN, 2)
    centered(draw, (1707, 660), "E-mails", font(29, True), WHITE)
    centered(draw, (1707, 712), "Mailpit local", font(22), MUTED)
    arrow(draw, (915, 470), (915, 610))
    arrow(draw, (1092, 708), (1155, 708))
    arrow(draw, (1507, 708), (1570, 708))

    footer(image, "Le même flux alimente l'analyse, la supervision et les notifications")
    return save_scene(image, 1, "architecture")


def screenshot_scene(
    index: int,
    name: str,
    step: str,
    title: str,
    subtitle: str,
    source: str,
    caption: str,
) -> str:
    image = background()
    header(image, step, title, subtitle)
    screenshot = Image.open(ROOT / source).convert("RGB")
    screenshot.thumbnail((1660, 735), Image.Resampling.LANCZOS)
    card_x = (WIDTH - screenshot.width) // 2
    card_y = 160 + max(0, (735 - screenshot.height) // 2)
    shadow = Image.new("RGBA", (screenshot.width + 34, screenshot.height + 34), (0, 0, 0, 0))
    ImageDraw.Draw(shadow).rounded_rectangle(
        (17, 17, screenshot.width + 17, screenshot.height + 17),
        radius=24,
        fill=(0, 0, 0, 130),
    )
    shadow = shadow.filter(ImageFilter.GaussianBlur(14))
    image.paste(shadow, (card_x - 17, card_y - 10), shadow)

    mask = Image.new("L", screenshot.size, 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, screenshot.width, screenshot.height), radius=18, fill=255)
    image.paste(screenshot, (card_x, card_y), mask)
    ImageDraw.Draw(image).rounded_rectangle(
        (card_x - 2, card_y - 2, card_x + screenshot.width + 2, card_y + screenshot.height + 2),
        radius=20,
        outline="#3D6786",
        width=3,
    )

    rounded_rectangle(image, (160, 917, 1760, 1005), "#102943", 24, "#294E6B", 2)
    draw = ImageDraw.Draw(image)
    wrapped = wrap(caption, width=105)
    for line_index, line in enumerate(wrapped[:2]):
        centered(draw, (960, 935 + line_index * 31), line, font(23, line_index == 0), WHITE if line_index == 0 else MUTED)
    footer(image, "Source affichée en direct depuis les services locaux")
    return save_scene(image, index, name)


def conclusion_scene() -> str:
    image = background()
    draw = ImageDraw.Draw(image)
    rounded_rectangle(image, (720, 105, 1200, 168), GREEN, 31)
    centered(draw, (960, 119), "PLATEFORME OPÉRATIONNELLE", font(26, True), NAVY)
    centered(draw, (960, 235), "Un prototype Big Data complet", font(58, True), WHITE)
    centered(draw, (960, 305), "reproductible, observable et démontrable", font(40), CYAN)

    items = [
        ("01", "Ingestion batch et streaming"),
        ("02", "Architecture Bronze • Silver • Gold"),
        ("03", "Traitement distribué Spark sur deux workers"),
        ("04", "Dashboard décisionnel avec filtres et KPI"),
        ("05", "Alertes, cycle d'incident et notification e-mail"),
        ("06", "Déploiement local Docker Compose"),
    ]
    for item_index, (number, label) in enumerate(items):
        col = item_index % 2
        row = item_index // 2
        x = 270 + col * 720
        y = 430 + row * 145
        rounded_rectangle(image, (x, y, x + 625, y + 105), "#102943", 24, "#2C5676", 2)
        rounded_rectangle(image, (x + 20, y + 20, x + 85, y + 85), BLUE, 21)
        centered(draw, (x + 52, y + 37), number, font(22, True), WHITE)
        draw.text((x + 112, y + 35), label, font=font(25, True), fill=WHITE)

    footer(image, "Merci — Plateforme réalisée avec des données synthétiques")
    return save_scene(image, 10, "conclusion")


def main() -> None:
    scenes: list[tuple[str, int]] = []
    scenes.append((title_scene(), 5))
    scenes.append((architecture_scene(), 8))
    scenes.append(
        (
            screenshot_scene(
                2,
                "dashboard",
                "02 / 09",
                "Vue décisionnelle",
                "Indicateurs Gold consolidés et filtres métier",
                "01_dashboard_hd.png",
                "991 627 mesures Gold : production, énergie, consommation spécifique, disponibilité et validité.",
            ),
            7,
        )
    )
    scenes.append(
        (
            screenshot_scene(
                3,
                "quality",
                "03 / 09",
                "Qualité et alarmes",
                "Contrôle des données et analyse par atelier",
                "02_quality_hd.png",
                "Les agrégats permettent d'identifier rapidement les zones concentrant les alarmes industrielles.",
            ),
            5,
        )
    )
    scenes.append(
        (
            screenshot_scene(
                4,
                "streaming",
                "04 / 09",
                "Traitement temps réel",
                "Kafka et Spark Structured Streaming",
                "03_streaming_hd.png",
                "Les mesures sont consommées par fenêtres temporelles, puis persistées dans les couches Bronze et Gold.",
            ),
            5,
        )
    )
    scenes.append(
        (
            screenshot_scene(
                5,
                "notifications",
                "05 / 09",
                "Centre de notifications",
                "Détection, déduplication et suivi des incidents",
                "04_notifications_hd.png",
                "Chaque incident peut être ouvert, acquitté puis résolu. Les alertes répétées sont regroupées pour limiter le spam.",
            ),
            8,
        )
    )
    scenes.append(
        (
            screenshot_scene(
                6,
                "email",
                "06 / 09",
                "Notification par e-mail",
                "Preuve de livraison dans Mailpit",
                "07_mailpit_detail_hd.png",
                "L'e-mail contient la sévérité, le site, l'équipement, la valeur observée et le seuil déclencheur.",
            ),
            6,
        )
    )
    scenes.append(
        (
            screenshot_scene(
                7,
                "hdfs",
                "07 / 09",
                "Stockage distribué HDFS",
                "NameNode actif et deux DataNodes disponibles",
                "08_hdfs_hd.png",
                "Les données sont conservées dans un Data Lake distribué avec réplication et contrôle de capacité.",
            ),
            6,
        )
    )
    scenes.append(
        (
            screenshot_scene(
                8,
                "spark",
                "08 / 09",
                "Cluster Apache Spark",
                "Master ALIVE et deux workers distribués",
                "09_spark.png",
                "Le cluster fournit quatre cœurs et répartit les traitements batch, SQL et streaming sur deux workers.",
            ),
            6,
        )
    )
    scenes.append(
        (
            screenshot_scene(
                9,
                "pipelines",
                "09 / 09",
                "Pipelines et benchmarks",
                "Traçabilité des exécutions et mesure des performances",
                "05_pipelines_hd.png",
                "Les manifestes enregistrent le statut, la durée, les volumes lus, écrits et rejetés pour chaque pipeline.",
            ),
            6,
        )
    )
    scenes.append((conclusion_scene(), 5))

    concat_lines: list[str] = []
    for filename, duration in scenes:
        concat_lines.append(f"file '{filename}'")
        concat_lines.append(f"duration {duration}")
    concat_lines.append(f"file '{scenes[-1][0]}'")
    (SCENES / "concat.txt").write_text("\n".join(concat_lines) + "\n", encoding="utf-8")
    print(f"{len(scenes)} scènes créées dans {SCENES}")


if __name__ == "__main__":
    main()
