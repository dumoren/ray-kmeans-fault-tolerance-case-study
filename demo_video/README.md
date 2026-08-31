# Dashboard demo video

This folder contains an approximately 88-second, narration-ready walkthrough of the Ray K-Means Control Center.

## Files

- `output/ray_kmeans_dashboard_demo_silent.mp4` — presentation-ready video without narration.
- `VOICEOVER_SCRIPT.md` — timed narration script.
- `overlay_voiceover.sh` — overlays a recording on macOS.
- `overlay_voiceover.ps1` — overlays a recording on Windows.
- `build_demo_video.py` — rebuilds the video from the captured dashboard images.

## Add a voice-over on the Mac

Record the narration and export it, for example, as `~/Desktop/ray_voiceover.m4a`. Then run:

```bash
cd ~/ray_kmeans_case_study/demo_video
chmod +x overlay_voiceover.sh
./overlay_voiceover.sh ~/Desktop/ray_voiceover.m4a
```

The narrated file will be written to `output/ray_kmeans_dashboard_demo_narrated.mp4`.

## Rebuild the silent video on Windows

```powershell
cd "C:\Users\derek\Documents\distributed programming with ray\ray_kmeans_case_study"
.\.venv\Scripts\python.exe .\demo_video\build_demo_video.py
```
