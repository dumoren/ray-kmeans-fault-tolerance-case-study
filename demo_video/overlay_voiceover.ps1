param(
    [Parameter(Mandatory = $true)]
    [string]$AudioFile,
    [string]$OutputFile
)

$video = Join-Path $PSScriptRoot "output\ray_kmeans_dashboard_demo_silent.mp4"
if (-not $OutputFile) {
    $OutputFile = Join-Path $PSScriptRoot "output\ray_kmeans_dashboard_demo_narrated.mp4"
}

ffmpeg -y `
    -i $video `
    -i $AudioFile `
    -filter:a "loudnorm=I=-16:TP=-1.5:LRA=11,afade=t=in:st=0:d=0.4,afade=t=out:st=87:d=0.8" `
    -map 0:v:0 -map 1:a:0 `
    -c:v copy -c:a aac -b:a 192k -ar 48000 `
    -shortest -movflags +faststart `
    $OutputFile

Write-Host "Created: $OutputFile"
