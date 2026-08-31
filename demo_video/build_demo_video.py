from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


ROOT = Path(__file__).resolve().parent
ASSETS = ROOT / "assets"
GENERATED = ROOT / "generated"
OUTPUT = ROOT / "output"
WIDTH, HEIGHT = 1920, 1080
FPS = 30


SCENES = [
    (None, "Ray K-Means Control Center", "Two laptops. One Ray cluster. Visible fault tolerance.", 5),
    ("01_healthy_live.png", "Healthy two-node run", "The Mac head and Windows worker share the K-means workload.", 14),
    ("02_recovery_prompt.png", "Recovery: failure prompt", "The dashboard tells the presenter exactly when to stop the Windows worker.", 14),
    ("02_recovery_live.png", "Automatic recovery", "Ray retries unfinished partitions on the surviving Mac and preserves correctness.", 14),
    ("03_retries_disabled.png", "Retries disabled", "With automatic retries removed, the same worker loss becomes an expected failure.", 13),
    ("04_history.png", "History and evidence", "Every completed, failed, or aborted experiment remains available for review.", 12),
    ("05_healthy_history.png", "Readable results", "Metrics, the live timeline, history, and raw logs turn console output into a clear story.", 10),
    (None, "The takeaway", "Ray distributes work, detects node loss, and can recover automatically.", 6),
]


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    name = "segoeuib.ttf" if bold else "segoeui.ttf"
    path = Path("C:/Windows/Fonts") / name
    return ImageFont.truetype(str(path), size)


def gradient_background() -> Image.Image:
    image = Image.new("RGB", (WIDTH, HEIGHT), "#061521")
    pixels = image.load()
    for y in range(HEIGHT):
        for x in range(WIDTH):
            glow = max(0.0, 1.0 - (((x - 340) ** 2 + (y - 280) ** 2) ** 0.5) / 1100)
            pixels[x, y] = (
                int(5 + 4 * glow),
                int(18 + 18 * glow),
                int(29 + 33 * glow),
            )
    return image


def title_card(title: str, subtitle: str) -> Image.Image:
    image = gradient_background()
    draw = ImageDraw.Draw(image)
    blue = "#39A9FF"
    green = "#52D784"
    draw.rounded_rectangle((150, 190, 238, 278), radius=18, fill=blue)
    draw.line((174, 234, 214, 234), fill="#061521", width=9)
    draw.line((194, 211, 194, 257), fill="#061521", width=9)
    draw.text((150, 350), title, font=font(72, True), fill="#F4F8FC")
    draw.text((154, 455), subtitle, font=font(34), fill="#B4C3D1")
    draw.rounded_rectangle((150, 590, 620, 658), radius=34, outline=green, width=2)
    draw.text((186, 605), "DISTRIBUTED K-MEANS WITH RAY", font=font(24, True), fill=green)
    return image


def screenshot_card(source: Path, title: str, subtitle: str) -> Image.Image:
    screenshot = Image.open(source).convert("RGB").resize((WIDTH, HEIGHT), Image.Resampling.LANCZOS)
    overlay = Image.new("RGBA", (WIDTH, HEIGHT), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    box = (48, 872, 1210, 1032)
    draw.rounded_rectangle(box, radius=22, fill=(4, 17, 28, 228), outline=(57, 169, 255, 170), width=2)
    draw.text((82, 897), title, font=font(37, True), fill="#F4F8FC")
    draw.text((84, 955), subtitle, font=font(25), fill="#B4C3D1")
    return Image.alpha_composite(screenshot.convert("RGBA"), overlay).convert("RGB")


def run(command: list[str]) -> None:
    subprocess.run(command, check=True)


def main() -> None:
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise SystemExit("ffmpeg was not found on PATH")

    GENERATED.mkdir(exist_ok=True)
    OUTPUT.mkdir(exist_ok=True)
    clips: list[Path] = []

    for index, (asset, title, subtitle, duration) in enumerate(SCENES, start=1):
        frame = title_card(title, subtitle) if asset is None else screenshot_card(ASSETS / asset, title, subtitle)
        frame_path = GENERATED / f"scene_{index:02d}.png"
        clip_path = GENERATED / f"scene_{index:02d}.mp4"
        frame.save(frame_path, quality=95)
        fade_out = max(0.0, duration - 0.4)
        frames = duration * FPS
        filter_graph = (
            f"zoompan=z='min(zoom+0.00010,1.025)':"
            f"x='iw/2-(iw/zoom/2)':y='ih/2-(ih/zoom/2)':"
            f"d={frames}:s={WIDTH}x{HEIGHT}:fps={FPS},"
            f"fade=t=in:st=0:d=0.35,fade=t=out:st={fade_out}:d=0.35,format=yuv420p"
        )
        run([
            ffmpeg, "-y", "-loop", "1", "-i", str(frame_path),
            "-vf", filter_graph, "-t", str(duration), "-r", str(FPS),
            "-an", "-c:v", "libx264", "-preset", "medium", "-crf", "18", str(clip_path),
        ])
        clips.append(clip_path)

    concat_path = GENERATED / "clips.txt"
    concat_path.write_text("".join(f"file '{clip.as_posix()}'\n" for clip in clips), encoding="utf-8")
    final_path = OUTPUT / "ray_kmeans_dashboard_demo_silent.mp4"
    run([
        ffmpeg, "-y", "-f", "concat", "-safe", "0", "-i", str(concat_path),
        "-c", "copy", "-movflags", "+faststart", str(final_path),
    ])
    print(final_path)


if __name__ == "__main__":
    main()
