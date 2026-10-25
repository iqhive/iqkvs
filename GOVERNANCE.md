# Governance

## Roles

A core owner holds the packages they own; a maintainer holds the repository.
The ownership map (`CODEOWNERS`) says which is which.

## Decisions

An API change, a default, or a criterion is decided in the open: the problem,
the options weighed and the measurement or check that settles it are recorded
with the change. A change that alters a published number is not merged without
the run that produced the new one.

## Review

One maintainer's approval merges a change, from a core owner for the packages
under core ownership. A release is cut from a green build by a maintainer, and
the release notes are the changelog's entry for it.
