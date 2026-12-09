<#
  E2-04 - Equivalente a kill -STOP / kill -CONT no Windows (decisão do Tiago).

  Congela todas as threads de um processo com NtSuspendProcess (ntdll.dll) e retoma-as com
  NtResumeProcess. Como o kill -STOP, o processo não morre nem fecha ligações: só deixa de
  correr. Para o líder, a réplica deixa de enviar HB e passa a SUSPEITA (6 s) e a MORTA (10 s).

  Exemplos:
    .\suspender.ps1 -Replica A -Segundos 8      # suspende A, espera 8 s e retoma
    .\suspender.ps1 -Replica A                  # só suspende (kill -STOP)
    .\suspender.ps1 -Replica A -Retomar         # só retoma (kill -CONT)
    .\suspender.ps1 -ProcessId 1234 -Segundos 10

  Se o PowerShell recusar correr scripts:
    powershell -ExecutionPolicy Bypass -File .\suspender.ps1 -Replica A -Segundos 8
#>
param(
    [string]$Replica,
    [int]$ProcessId,
    [double]$Segundos = 0,
    [switch]$Retomar
)

Add-Type -Namespace TPF -Name Nt -MemberDefinition @'
[System.Runtime.InteropServices.DllImport("ntdll.dll")]
public static extern int NtSuspendProcess(System.IntPtr processHandle);
[System.Runtime.InteropServices.DllImport("ntdll.dll")]
public static extern int NtResumeProcess(System.IntPtr processHandle);
'@

function Get-ProcessoReplica([string]$id) {
    # A réplica corre com "java -jar tpf-replica-...jar <id> ws://..." ou "tpf.ReplicaService <id> ws://...".
    $padrao = "(SNAPSHOT\.jar|tpf\.ReplicaService) $([regex]::Escape($id)) ws"
    $p = @(Get-CimInstance Win32_Process -Filter "Name='java.exe'" | Where-Object CommandLine -match $padrao)
    if ($p.Count -ne 1) { throw "Esperava 1 processo da replica $id e encontrei $($p.Count)." }
    return $p[0].ProcessId
}

function Get-Instante { (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ") }

if (-not $ProcessId) {
    if (-not $Replica) { throw "Indicar -Replica <id> ou -ProcessId <pid>." }
    $ProcessId = Get-ProcessoReplica $Replica
}
$alvo = if ($Replica) { "replica $Replica (PID $ProcessId)" } else { "PID $ProcessId" }
$processo = Get-Process -Id $ProcessId

if ($Retomar) {
    [void][TPF.Nt]::NtResumeProcess($processo.Handle)
    "$alvo retomada em $(Get-Instante)"
    exit 0
}

$r = [TPF.Nt]::NtSuspendProcess($processo.Handle)
if ($r -ne 0) { throw "NtSuspendProcess falhou (0x{0:X8})" -f $r }
"$alvo suspensa em $(Get-Instante)"
if ($Segundos -gt 0) {
    Start-Sleep -Milliseconds ([int]($Segundos * 1000))
    [void][TPF.Nt]::NtResumeProcess($processo.Handle)
    "$alvo retomada em $(Get-Instante)"
}
