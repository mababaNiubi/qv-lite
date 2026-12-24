# Go CDVF conditional arithmetic prototype

Build: go build -o ../go_cdvf.exe ./go_cdvf (source in bin/audit/vm-compare-20261223/go_cdvf)
Run: go_cdvf.exe <PAN1> [decode]

Canonical decimal variable-precision float (CDVF): value = sign*M*10^(e-L+1), M = shortest-roundtrip decimal significant digits, trailing zeros stripped; zero kind via L=0+sign; special not in tested panels.
Conditional arithmetic code: sign single adaptive model; L conditional prev L; exp conditional prev exp; digit j conditional D=(current prev digit, prev value same/prev/next position digits, prev2 same position digit, current L); Dirichlet counts init1 update+2 (alpha=.5), rescale >32768; series counts + exp min/max header. No text/BWT, no q/repair.
