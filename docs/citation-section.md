# The citation section

Every run publishes one entry under `Citation` in its report: an HTML page naming the published methods the
code the run executed drew on. The page is rendered from one JSON document the run writes beside it, and this
page states both forms, so a reader can take the values without the report and can read a generated record
without the code that wrote it.

## What the section holds

- **A legend.** It states the relation mapping: `derived-from` and `converges-with` are each narrower than
  CiTO's `usesMethodIn` — the first names a work this code took the method from, the second one whose method it
  reached without taking it from that work — so neither relation may be read as the whole of a method's use.
- **The counts.** The number of method tags the scan read and the number of modules it parsed, with the three
  statements no run measures: whether every implemented published method has an entry, whether every
  implementing function is tagged, and whether each entry's relation kind is true.
- **Three tables**, and an entry appears in exactly one of them by its relation:
  - *Methods taken from these works* — `derived-from`.
  - *Methods that match these works and were not taken from them* — `converges-with`.
  - *Works whose relation to the code is not recorded* — an entry that states no relation.

Each row shows the entry's identifier, its reference, its policy, its disposition with the grounds of every
equation that did not conform, its bound and conforming equation counts, and the rules that recorded it. The
word *independently* appears only on a `converges-with` row whose `first_implemented` date precedes the work's
`issued` date, compared part by part to the precision that date states, beside that date and the artifact it
names.

Nothing on the page is a time, a host or a job name: two runs of one copy over the same inputs write the same
bytes.

## The fixed layout of a reference

One reference is one paragraph of segments joined by `. `, with a full stop at the end, and each segment
omitted when the work does not state it:

```
{authors} ({year}). {title}. {container} {volume}({issue}), {page}. {locator}
```

- `authors` is each author as `Family, Given` — `Family` alone when the register states no given name — joined
  by `; `.
- `year` is the first part of the work's `issued` date.
- `container` is the work's `container-title`; `volume` and `(issue)` follow it, and `, {page}` follows that.
- `locator` is `DOI: {doi}` when the register states one, else `URL: {url}`.

An entry whose register entry states no bibliographic field renders as its identifier alone.

## The record's keys

One JSON object, sorted by key, indented by two, with a trailing newline. Its `rule` is
`method-citations:{MAJOR}.{MINOR}`; the MAJOR is compared exactly by a reader and a MINOR travels, so a 1.x
reader reads a 1.1 record and returns a key it does not know beside the ones it does.

| Key | Value |
|---|---|
| `rule` | `method-citations:1.0` |
| `register_schema`, `register_content_revision` | the register's two header values |
| `toolkit_version` | the installed toolkit's version |
| `code_version` | the commit of the code the run executed |
| `relation_mapping` | the paragraph the legend states |
| `tag_count`, `modules_scanned` | the source scan's two counts over the package directory |
| `unmeasured` | the three statements no run measures |
| `status_table` | `read` or `absent` |
| `entries` | one object per named entry, ordered by identifier |

Each object under `entries` carries `id`, `disposition`, `grounds`, `policy`, `relation`, `basis`,
`first_implemented`, `first_implementation`, `equations`, `bound`, `conforming`, `producers` and
`bibliographic`. The last is the register entry's bibliographic fields under the register's own key names, so
the reference above is rendered from the record alone.

## The register's keys

The section's values come from the method register, one entry per published work. Its header holds `rule` (the
literal `method-register`), `schema` (a major and minor number) and `content_revision` (a whole number raised by
one for each entry added or corrected). Each `[[entry]]` holds the closed key set below; a key it does not name
is refused when a run loads it.

| Key | Required | Domain |
|---|---|---|
| `id` | yes | lower-case words joined by hyphens, no run of four digits, unique |
| `type` | yes | `article-journal`, `book`, `report` |
| `title` | yes | non-empty text |
| `author` | yes | a list of `{ family, given }` tables, each family name non-empty |
| `issued` | yes | `{ date-parts = [[year]] }`, `[[year, month]]` or `[[year, month, day]]` |
| `DOI`, `URL` | at least one | non-empty text |
| `container-title` | with `article-journal` | non-empty text |
| `volume`, `issue`, `page`, `publisher`, `edition` | no | non-empty text |
| `policy` | yes | `on-exercise` (named only by a run that exercised the method), `unconditional` |
| `equations` | yes | a list of `E-{nn}` identifiers, possibly empty, no duplicate |
| `relation` | no | `derived-from`, `converges-with`, or absent |
| `basis` | with `derived-from` | non-empty text; optional with `converges-with` |
| `first_implemented`, `first_implementation` | only with `converges-with` | an ISO date; non-empty text |
