# Teslim icin istenen iki .txt dosyasini uretir:
#   teslim\<grupNo>_kaynakkod.txt : projenin tum kaynak kodlari tek dosyada
#   teslim\<grupNo>.txt           : GitHub proje baglantisi
#
# Kullanim (proje klasorunde, PowerShell icinde):
#   Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
#   .\araclar\teslim_dosyalari.ps1 -GrupNo 54

param(
    [Parameter(Mandatory = $true)][string]$GrupNo,
    [string]$Baglanti = ""
)

$ErrorActionPreference = "Stop"
$kok = Split-Path -Parent $PSScriptRoot
Set-Location $kok

if (-not $Baglanti) {
    $Baglanti = (git remote get-url origin) -replace "\.git$", ""
}

# Kaynak kod sayilan dosyalar: git ile izlenen, asagidaki uzanti/adlara uyanlar.
$uzantilar = @(".py", ".sql", ".yml", ".yaml", ".json", ".ps1", ".md", ".txt")
$adlar = @("Dockerfile", ".env.example", ".gitignore", ".gitattributes")
# Uretilmis buyuk veri dosyalari (yol agi, harita verisi, egitilmis ag agirliklari) kaynak kod degildir.
$haric = @("sumo/ag/mersin.net.xml", "sumo/osm/", "yapilandirma/madqn_agirliklar.json")

$dosyalar = git ls-files | Where-Object {
    $yol = $_
    $ad = Split-Path $yol -Leaf
    $uygun = ($uzantilar -contains [IO.Path]::GetExtension($yol)) -or ($adlar -contains $ad) `
        -or ($yol -like "sumo/sinyal/*.xml") -or ($yol -like "sumo/talep/*.xml") -or ($yol -like "sumo/ag/*.nod.xml")
    $dislanan = $false
    foreach ($h in $haric) { if ($yol.StartsWith($h)) { $dislanan = $true } }
    $uygun -and -not $dislanan
} | Sort-Object

New-Item -ItemType Directory -Force -Path "teslim" | Out-Null
$cikti = Join-Path $kok "teslim\${GrupNo}_kaynakkod.txt"
$utf8 = New-Object System.Text.UTF8Encoding($false)
$yazici = New-Object System.IO.StreamWriter($cikti, $false, $utf8)
try {
    $yazici.WriteLine("Proje: Gercek Zamanli Buyuk Veri Tabanli Adaptif Trafik Sinyal Kontrol Sistemi")
    $yazici.WriteLine("GitHub: $Baglanti")
    $yazici.WriteLine("Dosya sayisi: $($dosyalar.Count)")
    foreach ($d in $dosyalar) {
        $yazici.WriteLine("")
        $yazici.WriteLine("=" * 100)
        $yazici.WriteLine("DOSYA: $d")
        $yazici.WriteLine("=" * 100)
        $yazici.WriteLine([IO.File]::ReadAllText((Join-Path $kok $d), [Text.Encoding]::UTF8))
    }
} finally {
    $yazici.Close()
}
[IO.File]::WriteAllText((Join-Path $kok "teslim\${GrupNo}.txt"), $Baglanti + "`r`n", $utf8)

Write-Host "Uretildi: teslim\${GrupNo}_kaynakkod.txt ($($dosyalar.Count) dosya, $([math]::Round((Get-Item $cikti).Length / 1KB)) KB)"
Write-Host "Uretildi: teslim\${GrupNo}.txt ($Baglanti)"
