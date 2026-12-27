"""Read-only reconciliation investigator agent.

The package turns a published snapshot row into an evidence-cited dossier. It
never computes money on its own: fee and net figures come from FeeEngine, and
the verifier rejects any figure that did not come from a tool result.
"""
