param(
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$Url,

    [Parameter(Mandatory = $false)]
    [string]$Out = "$env:USERPROFILE\Downloads",

    [Parameter(Mandatory = $false)]
    [int]$Workers = 12,

    [Parameter(Mandatory = $false)]
    [int]$MaxWorkers = 32
)

python "$PSScriptRoot\flash_dl.py" $Url -o $Out -w $Workers -m $MaxWorkers
