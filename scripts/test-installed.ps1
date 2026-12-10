param(
  [string[]]$TestFiles = @('installed-stream.integration.mjs', 'lifecycle.integration.mjs', 'history.integration.mjs')
)
$ErrorActionPreference = 'Stop'
if (-not $env:DSH_NODE_EXECUTABLE -or -not $env:DSH_INSTALL_DIR) {
  throw 'Run this script from a DSH terminal with DSH_NODE_EXECUTABLE and DSH_INSTALL_DIR set.'
}
$projectRoot = Split-Path -Parent $PSScriptRoot
foreach ($testName in $TestFiles) {
  $testPath = (Resolve-Path -LiteralPath (Join-Path $projectRoot ('test/' + $testName))).Path
  $testUrl = ([uri]$testPath).AbsoluteUri
  $program = "import('$testUrl')"
  $start = New-Object System.Diagnostics.ProcessStartInfo
  $start.FileName = $env:DSH_NODE_EXECUTABLE
  $start.Arguments = '-e "' + $program + '"'
  $start.UseShellExecute = $false
  $start.CreateNoWindow = $true
  $start.RedirectStandardOutput = $true
  $start.RedirectStandardError = $true
  $start.EnvironmentVariables['ELECTRON_RUN_AS_NODE'] = '1'
  $process = New-Object System.Diagnostics.Process
  $process.StartInfo = $start
  [void]$process.Start()
  $errorTask = $process.StandardError.ReadToEndAsync()
  $output = $process.StandardOutput.ReadToEnd()
  $process.WaitForExit()
  $errors = $errorTask.GetAwaiter().GetResult()
  if ($output) { Write-Output $output }
  if ($errors) { Write-Output $errors }
  $resultCode = $process.ExitCode
  $process.Dispose()
  if ($resultCode -ne 0) { exit $resultCode }
}
