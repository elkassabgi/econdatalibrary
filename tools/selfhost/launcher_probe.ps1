# Read-only structure probe for tools/run_local_heavy.ps1, used by tools/selfhost/t0_ready.py (check "launcher").
# It PARSES the script with PowerShell's own parser and never runs a line of it. Output, one fact per line, "|" apart:
#   PARSE_ERRORS|n
#   ASSIGN|variable|line|right-hand text       every assignment to $selfHosted, $cutOut or $cutRc
#   STOP|line|True or False                    the "answer is not 0 or 1" test: does its body end with a nonzero exit
#   BACKEND|branch|line|value                  every assignment to $env:AQUEDUCT_BACKEND
#   FLAG|branch|line|flag                      every string that holds --pull-state or --push-state
#   OTHER|line|text                            a use of these names that this probe does not understand
#   INCLUDE|line|text                          every dot-sourced file
#   DONE                                       last line: the probe reached its end
# branch = T0 (only after the cut), CLOUD (only before it), ANY (both) - by the enclosing "if ($selfHosted) {} else {}".
param([Parameter(Mandatory = $true)][string]$Path)
$ErrorActionPreference = 'Stop'
$tokens = $null; $errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($Path, [ref]$tokens, [ref]$errors)
'PARSE_ERRORS|' + $errors.Count

function Get-Flat([string]$Text) { return ($Text -replace '\s+', ' ').Trim() }

function Get-Branch($Node) {
    $p = $Node.Parent
    while ($p) {
        # Inside a function, a script block literal or a trap the text does not say when the code runs.
        if ($p -is [System.Management.Automation.Language.FunctionDefinitionAst]) { return 'ANY' }
        if ($p -is [System.Management.Automation.Language.ScriptBlockExpressionAst]) { return 'ANY' }
        if ($p -is [System.Management.Automation.Language.IfStatementAst]) {
            if ((Get-Flat $p.Clauses[0].Item1.Extent.Text) -eq '$selfHosted') {
                $s = $Node.Extent.StartOffset
                $body = $p.Clauses[0].Item2.Extent
                if ($s -ge $body.StartOffset -and $s -lt $body.EndOffset) { return 'T0' }
                # an elseif or else of that same statement runs only when $selfHosted is false
                if ($s -ge $body.EndOffset) { return 'CLOUD' }
            }
        }
        $p = $p.Parent
    }
    return 'ANY'
}

$names = @('selfHosted', 'cutOut', 'cutRc')
$understood = @{}
foreach ($a in $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.AssignmentStatementAst] }, $true)) {
    foreach ($v in $a.Left.FindAll({ param($n) $n -is [System.Management.Automation.Language.VariableExpressionAst] }, $true)) {
        $name = $v.VariablePath.UserPath
        $bare = $name -replace '^(script|global|local|private|variable):', ''
        if ($names -contains $bare) {
            'ASSIGN|' + $bare + '|' + $a.Extent.StartLineNumber + '|' + $a.Operator + ' ' + (Get-Flat $a.Right.Extent.Text)
        }
        if ($name -eq 'env:AQUEDUCT_BACKEND') {
            $understood[$v.Extent.StartOffset] = $true
            $value = '?'
            $e = $a.Right
            if ($e -is [System.Management.Automation.Language.CommandExpressionAst] -and
                $e.Expression -is [System.Management.Automation.Language.StringConstantExpressionAst] -and
                [string]$a.Operator -eq 'Equals') { $value = $e.Expression.Value }
            'BACKEND|' + (Get-Branch $a) + '|' + $a.Extent.StartLineNumber + '|' + $value
        }
    }
}

# Any other mention of the backend variable, or of the three names as plain text (Set-Variable, [ref], foreach).
foreach ($v in $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.VariableExpressionAst] }, $true)) {
    if ($v.VariablePath.UserPath -eq 'env:AQUEDUCT_BACKEND' -and -not $understood.ContainsKey($v.Extent.StartOffset)) {
        'OTHER|' + $v.Extent.StartLineNumber + '|' + (Get-Flat $v.Parent.Extent.Text)
    }
    if ($names -contains $v.VariablePath.UserPath) {
        if ($v.Parent -is [System.Management.Automation.Language.ForEachStatementAst] -and
            $v.Parent.Variable -eq $v) { 'OTHER|' + $v.Extent.StartLineNumber + '|foreach writes ' + $v.Extent.Text }
        if ($v.Parent -is [System.Management.Automation.Language.ConvertExpressionAst] -and
            $v.Parent.Type.Extent.Text -eq '[ref]') { 'OTHER|' + $v.Extent.StartLineNumber + '|[ref]' + $v.Extent.Text }
        if ($v.Parent -is [System.Management.Automation.Language.UnaryExpressionAst] -and
            [string]$v.Parent.TokenKind -match 'PlusPlus|MinusMinus') { 'OTHER|' + $v.Extent.StartLineNumber + '|' + $v.Parent.Extent.Text }
    }
}
$strings = $ast.FindAll({ param($n)
    $n -is [System.Management.Automation.Language.StringConstantExpressionAst] -or
    $n -is [System.Management.Automation.Language.ExpandableStringExpressionAst] }, $true)
foreach ($s in $strings) {
    foreach ($flag in @('--pull-state', '--push-state')) {
        if ($s.Value.ToLowerInvariant().Contains($flag)) {
            'FLAG|' + (Get-Branch $s) + '|' + $s.Extent.StartLineNumber + '|' + $flag
        }
    }
    if ($s.Value -match 'AQUEDUCT_BACKEND' -or $names -contains $s.Value) {
        'OTHER|' + $s.Extent.StartLineNumber + '|' + (Get-Flat $s.Extent.Text)
    }
}
foreach ($c in $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.CommandAst] }, $true)) {
    if ([string]$c.InvocationOperator -eq 'Dot') { 'INCLUDE|' + $c.Extent.StartLineNumber + '|' + (Get-Flat $c.Extent.Text) }
    if (@('Invoke-Expression', 'iex') -contains $c.GetCommandName()) {
        'OTHER|' + $c.Extent.StartLineNumber + '|' + (Get-Flat $c.Extent.Text)
    }
}
foreach ($i in $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.IfStatementAst] }, $true)) {
    $cond = Get-Flat $i.Clauses[0].Item1.Extent.Text
    if ($cond -eq "`$cutRc -ne 0 -or (`$cutOut -ne '0' -and `$cutOut -ne '1')" -and (Get-Branch $i) -eq 'ANY' -and
        $i.Parent.Parent -eq $ast) {
        $last = $i.Clauses[0].Item2.Statements | Select-Object -Last 1
        'STOP|' + $i.Extent.StartLineNumber + '|' + ((Get-Flat $last.Extent.Text) -match '^exit [1-9][0-9]*$')
    }
}
'DONE'
