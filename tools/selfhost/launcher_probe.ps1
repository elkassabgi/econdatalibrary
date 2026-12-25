# Read-only structure probe for tools/run_local_heavy.ps1, used by tools/selfhost/t0_ready.py (check "launcher").
# It PARSES the script with PowerShell's own parser and never runs a line of it. It only states facts; t0_ready.py
# decides. Output, one fact per line, "|" apart (free text is always the last field):
#   PARSE_ERRORS|n
#   ASSIGN|variable|line|operator and right side     $selfHosted, $cutOut, $cutRc, $repo, $pythonExe, $srcArgs, $pubArgs, $yearArgs
#   STOP|line|True or False                          the "answer is not 0 or 1" test: True = its only way out is
#                                                    a nonzero exit as its last statement, and it has no else
#   BACKEND|branch|place|line|value                  every assignment to $env:AQUEDUCT_BACKEND
#   FLAG|branch|line|flag                            every string that is or holds --pull-state / --push-state, also
#                                                    a short form of one (argparse takes --pull)
#   CALL|branch|place|line|name|text                 every command; name is empty when it is not plain text
#   FUNC|line|name                                   every function defined here
#   EXIT|branch|place|line|text                      every exit, return, throw, break or continue
#   INCLUDE|line|text                                every dot-sourced file
#   OTHER|line|text                                  a use of these names that this probe does not understand
#   DONE                                             last line: the probe reached its end
# branch = T0 (only after the cut), CLOUD (only before it), ANY (both) - by the enclosing "if ($selfHosted) {} else {}".
# place  = TOP (script level, or a try body there: always reached), DIRECT (the body of an "if ($selfHosted)" that is
#          itself at TOP), FUNC (inside a function or script block: may never run), INNER (anything else).
param([Parameter(Mandatory = $true)][string]$Path)
$ErrorActionPreference = 'Stop'
$tokens = $null; $errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($Path, [ref]$tokens, [ref]$errors)
'PARSE_ERRORS|' + $errors.Count

function Get-Flat([string]$Text) { return ($Text -replace '\s+', ' ').Trim() }

$byKind = @{}            # the parser's node type -> its nodes; one walk of the tree for all questions below
foreach ($n in $ast.FindAll({ $true }, $true)) {
    $kind = $n.GetType().Name
    if (-not $byKind.ContainsKey($kind)) { $byKind[$kind] = New-Object System.Collections.ArrayList }
    [void]$byKind[$kind].Add($n)
}
function Find-Node([string[]]$Kinds) {
    foreach ($k in $Kinds) { if ($byKind.ContainsKey($k)) { $byKind[$k] } }
}

function Test-Within($Node, $Outer) {
    return $Node.Extent.StartOffset -ge $Outer.Extent.StartOffset -and $Node.Extent.EndOffset -le $Outer.Extent.EndOffset
}

function Get-Branch($Node) {
    $p = $Node.Parent
    while ($p) {
        # Inside a function, a script block literal or a trap the text does not say when the code runs.
        if ($p -is [System.Management.Automation.Language.FunctionDefinitionAst]) { return 'ANY' }
        if ($p -is [System.Management.Automation.Language.ScriptBlockExpressionAst]) { return 'ANY' }
        if ($p -is [System.Management.Automation.Language.IfStatementAst]) {
            if ((Get-Flat $p.Clauses[0].Item1.Extent.Text) -eq '$selfHosted') {
                if (Test-Within $Node $p.Clauses[0].Item2) { return 'T0' }
                # an elseif or else of that same statement runs only when $selfHosted is false
                if ($Node.Extent.StartOffset -ge $p.Clauses[0].Item2.Extent.EndOffset) { return 'CLOUD' }
            }
        }
        $p = $p.Parent
    }
    return 'ANY'
}

function Get-Place($Node) {
    $direct = $false; $place = 'TOP'
    $p = $Node.Parent
    while ($p) {
        if ($p -is [System.Management.Automation.Language.FunctionDefinitionAst] -or
            $p -is [System.Management.Automation.Language.ScriptBlockExpressionAst] -or
            $p -is [System.Management.Automation.Language.TrapStatementAst]) { return 'FUNC' }
        if ($p -is [System.Management.Automation.Language.TryStatementAst]) {
            if (-not (Test-Within $Node $p.Body)) { $place = 'INNER' }
        } elseif ($p -is [System.Management.Automation.Language.IfStatementAst]) {
            if (-not $direct -and $place -eq 'TOP' -and (Get-Flat $p.Clauses[0].Item1.Extent.Text) -eq '$selfHosted' -and
                $Node.Parent -eq $p.Clauses[0].Item2) { $direct = $true } else { $place = 'INNER' }
        } elseif (-not ($p -is [System.Management.Automation.Language.StatementBlockAst] -or
                        $p -is [System.Management.Automation.Language.NamedBlockAst] -or
                        $p -is [System.Management.Automation.Language.ScriptBlockAst] -or
                        $p -is [System.Management.Automation.Language.PipelineAst] -or
                        $p -is [System.Management.Automation.Language.AssignmentStatementAst])) { $place = 'INNER' }
        $p = $p.Parent
    }
    if ($place -eq 'TOP' -and $direct) { return 'DIRECT' }
    return $place
}

$names = @('selfHosted', 'cutOut', 'cutRc')
$watched = $names + @('repo', 'pythonExe', 'srcArgs', 'pubArgs', 'yearArgs')
$assigned = @{}          # the places where one of these variables is written by a plain assignment
$backend = @{}
foreach ($a in (Find-Node 'AssignmentStatementAst')) {
    foreach ($v in $a.Left.FindAll({ param($n) $n -is [System.Management.Automation.Language.VariableExpressionAst] }, $true)) {
        $name = $v.VariablePath.UserPath
        $bare = $name -replace '^(script|global|local|private|variable):', ''
        if ($watched -contains $bare) {
            $assigned[$v.Extent.StartOffset] = $true
            'ASSIGN|' + $bare + '|' + $a.Extent.StartLineNumber + '|' + $a.Operator + ' ' + (Get-Flat $a.Right.Extent.Text)
        }
        if ($name -eq 'env:AQUEDUCT_BACKEND') {
            $backend[$v.Extent.StartOffset] = $true
            $value = '?'
            $e = $a.Right
            if ($e -is [System.Management.Automation.Language.CommandExpressionAst] -and
                $e.Expression -is [System.Management.Automation.Language.StringConstantExpressionAst] -and
                [string]$a.Operator -eq 'Equals') { $value = $e.Expression.Value }
            'BACKEND|' + (Get-Branch $a) + '|' + (Get-Place $a) + '|' + $a.Extent.StartLineNumber + '|' + $value
        }
    }
}

# The stop on an answer that is not 0 or 1.
$stop = $null
$ways = @('ExitStatementAst', 'ReturnStatementAst', 'ThrowStatementAst', 'BreakStatementAst', 'ContinueStatementAst')
$leaves = @(Find-Node $ways)
foreach ($i in (Find-Node 'IfStatementAst')) {
    $cond = Get-Flat $i.Clauses[0].Item1.Extent.Text
    if ($cond -eq "`$cutRc -ne 0 -or (`$cutOut -ne '0' -and `$cutOut -ne '1')" -and $i.Parent.Parent -eq $ast) {
        $stop = $i
        $last = $i.Clauses[0].Item2.Statements | Select-Object -Last 1
        $inside = @($leaves | Where-Object { Test-Within $_ $i })
        'STOP|' + $i.Extent.StartLineNumber + '|' + ($i.Clauses.Count -eq 1 -and $null -eq $i.ElseClause -and
            $inside.Count -eq 1 -and $inside[0] -eq $last -and (Get-Flat $last.Extent.Text) -match '^exit [1-9][0-9]*$')
    }
    foreach ($c in $i.Clauses) {
        # a branch that is always or never taken hides what the script does
        if ((Get-Flat $c.Item1.Extent.Text) -match '^\(*(\$true|\$false|\$null|[0-9]+)\)*$') {
            'OTHER|' + $c.Item1.Extent.StartLineNumber + '|if (' + (Get-Flat $c.Item1.Extent.Text) + ')'
        }
    }
}

# Every other place that names these variables. The answer may be read only in the forms collected here: a copy of
# it, or a test in another form, is a switch this probe would not see.
$okay = @()
if ($stop) { $okay += $stop }
foreach ($a in (Find-Node 'AssignmentStatementAst')) {
    if ((Get-Flat $a.Extent.Text) -eq "`$selfHosted = (`$cutOut -eq '1')") { $okay += $a }
}
foreach ($i in (Find-Node 'IfStatementAst')) {
    $c = $i.Clauses[0].Item1
    if (@('$selfHosted', '-not $selfHosted -and -not $SkipCiCheck') -contains (Get-Flat $c.Extent.Text)) { $okay += $c }
}
foreach ($c in (Find-Node 'CommandAst')) {
    if ($c.GetCommandName() -eq 'Test-NoProgressShouldStamp') {
        $okay += @($c.CommandElements | Where-Object { (Get-Flat $_.Extent.Text) -eq '(-not $selfHosted)' })
    }
}
foreach ($v in (Find-Node 'VariableExpressionAst')) {
    $name = $v.VariablePath.UserPath
    $bare = $name -replace '^(script|global|local|private|variable):', ''
    if ($name -eq 'env:AQUEDUCT_BACKEND') {
        if ($backend.ContainsKey($v.Extent.StartOffset)) { continue }
    } elseif ($names -notcontains $bare -or $assigned.ContainsKey($v.Extent.StartOffset) -or
              @($okay | Where-Object { Test-Within $v $_ }).Count) { continue }
    'OTHER|' + $v.Extent.StartLineNumber + '|' + $v.Extent.Text + ' in: ' + (Get-Flat $v.Parent.Extent.Text)
}

foreach ($s in (Find-Node @('StringConstantExpressionAst', 'ExpandableStringExpressionAst'))) {
    $text = $s.Value.ToLowerInvariant()
    foreach ($flag in @('--pull-state', '--push-state')) {
        if ($text.Contains($flag) -or ($text.Length -gt 2 -and $flag.StartsWith($text))) {
            'FLAG|' + (Get-Branch $s) + '|' + $s.Extent.StartLineNumber + '|' + $flag
        }
    }
    # "Env:..." as text is another road to the environment, also with a wildcard or a name built from pieces
    if ($text -match 'aqueduct_backend' -or $text -match '(?<![$\w{])env:' -or $names -contains $s.Value) {
        'OTHER|' + $s.Extent.StartLineNumber + '|' + (Get-Flat $s.Extent.Text)
    }
}

foreach ($c in (Find-Node 'CommandAst')) {
    if ([string]$c.InvocationOperator -eq 'Dot') {
        'INCLUDE|' + $c.Extent.StartLineNumber + '|' + (Get-Flat $c.Extent.Text)
    } else {
        'CALL|' + (Get-Branch $c) + '|' + (Get-Place $c) + '|' + $c.Extent.StartLineNumber + '|' + $c.GetCommandName() + '|' +
            (Get-Flat $c.Extent.Text)
    }
}
foreach ($m in (Find-Node 'InvokeMemberExpressionAst')) {
    'CALL|' + (Get-Branch $m) + '|' + (Get-Place $m) + '|' + $m.Extent.StartLineNumber + '|.' + $m.Member.Extent.Text + '|' +
        (Get-Flat $m.Extent.Text)
}
foreach ($f in (Find-Node 'FunctionDefinitionAst')) { 'FUNC|' + $f.Extent.StartLineNumber + '|' + $f.Name }
foreach ($x in $leaves) {
    'EXIT|' + (Get-Branch $x) + '|' + (Get-Place $x) + '|' + $x.Extent.StartLineNumber + '|' + (Get-Flat $x.Extent.Text)
}
'DONE'
