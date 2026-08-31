# Ray K-Means dashboard voice-over

Target length: approximately 88 seconds. Record at a calm pace and leave a short pause at each scene change.

## 0:00–0:05 — Title

“This is our Ray K-Means Control Center, built to make distributed execution and fault tolerance visible during our demonstration.”

## 0:05–0:19 — Healthy two-node run

“At the top, the dashboard confirms that both nodes are alive: the Mac is the Ray head node, and the Windows laptop is the worker. Together they provide twenty CPUs. The Results Inspector verifies the runtime, completed tasks, final inertia, and centroid accuracy.”

## 0:19–0:33 — Recovery prompt

“For the recovery experiment, Ray first places retryable K-means partitions on the Windows worker. We wait until the dashboard displays this failure prompt. Only then do we run the worker-stop command on Windows.”

## 0:33–0:47 — Automatic recovery

“When the worker disappears, the topology turns red and the connection is marked as lost. Because retries are enabled, Ray reschedules the unfinished partitions on the surviving Mac. The run still completes with the verified centroids.”

## 0:47–1:00 — Retries disabled

“We then repeat the same failure with retries disabled. This time the missing worker produces the expected task failure instead of automatic recovery. The comparison isolates the effect of Ray’s retry mechanism.”

## 1:00–1:12 — History

“The History panel retains each completed, failed, or aborted experiment. This gives us evidence of repeated trials without forcing the audience to interpret a long terminal transcript.”

## 1:12–1:22 — Results and diagnostics

“The live timeline explains the current phase, while the Results Inspector summarizes correctness and performance. Raw Ray logs remain available underneath for technical verification.”

## 1:22–1:28 — Closing

“The key result is that Ray distributes the K-means workload, detects node loss, and—when retries are enabled—recovers automatically.”

## Recording notes

- Record in a quiet room with Voice Memos, Audacity, OBS, or a phone recorder.
- Export as WAV, M4A, or MP3.
- Speak naturally; do not rush to hit each timestamp exactly.
- Leave roughly half a second of silence at the beginning and end.
- If your recording is longer than the video, shorten pauses or use the overlay script’s `-shortest` behavior after trimming.
