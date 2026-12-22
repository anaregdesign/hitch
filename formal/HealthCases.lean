import Hitch.Health

open Hitch.Health

-- Order is part of the test vector format. The two standalone modules
-- consume these rows through their own HTTP handlers.
def main : IO Unit := do
  for (path, route) in [("/livez", Route.live), ("/readyz", .ready),
      ("/metrics", .other), ("/readyz/", .other), ("/%72eadyz", .other)] do
    for (verb, method) in [("GET", Method.get), ("HEAD", .head), ("POST", .other)] do
      for active in [false, true] do
        for drain in [false, true] do
          for passed in [false, true] do
            IO.println s!"{verb} {path} {active} {drain} {passed} {status route method true active drain passed}"
