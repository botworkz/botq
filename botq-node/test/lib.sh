# For the two tests here: what is asked and what came of it, a line each. A test goes on after what is
# wrong, and ends with `exit "$status"`.
# shellcheck shell=bash
# shellcheck disable=SC2034  # who reads this file ends with status
status=0
ok() { echo "ok      $*"; }
bad() { echo "NOT OK  $*"; status=1; }
# yes WHAT COMMAND...: it succeeds.
yes() { local w=$1 out; shift; if out=$("$@" 2>&1); then ok "yes: $w"; else bad "no: $w: $out"; fi; }
# no WHAT COMMAND...: it fails, for whatever reason.
no() { local w=$1 out; shift; if out=$("$@" 2>&1); then bad "yes: $w: $out"; else ok "no: $w"; fi; }
# no_for WHY WHAT COMMAND...: it fails, and says why (one of the lines of WHY).
no_for() {
    local why=$1 w=$2 out by=''; shift 2
    if out=$("$@" 2>&1); then bad "yes: $w: $out"; return; fi
    [[ ! $out =~ ValidatingAdmissionPolicy\ \'([a-z-]+)\' ]] || by=" (${BASH_REMATCH[1]})"
    if grep -qF -- "$why" <<<"$out"; then ok "no: $w$by"; else bad "no, but not for '$why': $w: $out"; fi
}
