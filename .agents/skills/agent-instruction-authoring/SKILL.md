---
name: agent-instruction-authoring
description: >-
  Load before writing, editing, fixing, or reviewing text written to direct an AI agent: a SKILL.md, an AGENTS.md or
  CLAUDE.md, a rules file, a persona, a review checklist, a brief that a skill, script, or workflow keeps, or the
  rules of a decision record. Load it above all when a case, an eval run, or a user reports a bad output and you are
  about to change the instruction that produced it, before the first line of the fix: that is where narrow patches
  enter. Also load it to review such a change in a diff. Governs what the instructions say, in any harness: rules that
  hold for a class of situations, the condition under which each rule does not apply, where a rule lives, and how to
  tell a general rule from a patch for one case. Not for source code, doc comments, docs pages, or commit messages.
  For a decision record, also load adr-authoring where it is installed: it takes precedence. Package layout and
  installation belong to apm-authoring, wording to the developer-style skill of the text's language.
---

# Authoring agent instructions

An instruction is a text written to direct an agent: it states what the agent does, or what the agent's work must
satisfy. A `SKILL.md`, an `AGENTS.md` or `CLAUDE.md`, a rule file, a persona, a review checklist, a brief that a skill,
a script, or a workflow keeps, and the rules of a decision record are instructions; for a brief kept as a string in a
script, the brief is the instruction and the code around it is not. In a decision record, `adr-authoring` takes
precedence wherever it has a rule, such as which rules the record states, how each is written, and how an accepted
record changes; the rules below apply to the record's rules where it has none, and not to the rest of the record. Source
code, a documentation page, and a commit message describe the code or the change, even when an agent reads them and
checks its work against them, and are out of scope; a doc comment, a documentation page, and a commit message each have
their own authoring skill.

An instruction is read by an agent in a situation its writer never saw. The agent treats every sentence as an order and
applies it wherever the words match. The rules below keep an instruction general enough to help in that situation and
bounded enough to stay quiet where it does not apply. They govern writing a new instruction, editing one, and reviewing
a diff of one.

## 1. Write only what changes what the agent does

Every sentence of an instruction enters the agent's context whenever the instruction does: a root `AGENTS.md` or
`CLAUDE.md` on every task, a scoped instruction file on every task it applies to, a skill on every task that loads it, a
brief on every call, whether or not that task needs the sentence. A sentence earns that place only where an agent
without it would act differently: a convention of the project, an order of steps the agent cannot infer, a failure that
looks fine in the output. The agent already knows what any practitioner of its field knows: the vocabulary, such as "an
idempotent request has the same effect when sent twice", and the standard procedures of the field's common tools, such
as adding a dependency with the build tool. A sentence that states them changes nothing the agent does and stays out,
unless the project uses the term or the procedure in another way, because there the agent's prior is wrong. For any
other sentence, the check of rule 8 tells whether an agent acts differently with it: a clause that does not, on the
inputs where its condition holds, is noise. Leave it out, and delete one already there.

## 2. Write for a class of situations

Each sentence has to hold for a class of situations, not only for the input in front of the writer, because the agent
applies it to inputs nobody tested. An example shows one member of the class, and one example per rule is usually
enough. Across an instruction, draw the examples from unrelated domains, such as a database migration in one rule and a
translation file in the next, so that the agent can tell each rule from the details of its example. Examples from one
repository or one domain teach the agent that the rules are about that domain. An instruction that covers one domain by
design, such as the usage guide of a library, takes its examples from that domain, and spreads them across the different
inputs the instruction serves: two calls that fail in different ways, not one call twice.

## 3. Name the class before fixing a failed case

When a case, an eval run, or a user shows a bad output, write down the class of the failure before editing: what the
agent did wrong, in words that also describe other inputs. "The commit body guessed at a cause it had not verified" is a
class; "the body in case 14 said *probably a race*" is an instance. Then search the instruction for the rule that
already governs that class. Where one exists, sharpen it, move it to the place the agent reads at that moment, or delete
the text that contradicts it: a new rule beside the old one leaves the agent two rules to reconcile. Changing or
deleting text is the default fix, and each added line needs a reason why no existing rule could carry it.

A failure is not always the instruction's. A check that grades the wrong thing, a broken harness, or a single run that
ignored a clear rule is fixed in the check, the harness, or with more runs, and the instruction stays as it is.

## 4. Give every rule its boundary

An agent applies "do X" to every input its words fit, including inputs where X is noise. Each "do X" therefore states
when X is not needed: the input on which the item is absent, or the test that tells. "Name the rollback step of the
migration" becomes "Name the rollback step; a migration that leaves tables and data the previous release still reads
and writes correctly needs none." A limit on how much to write, such as "one sentence", bounds X where it is owed and
still lets it onto every other input: only the condition for its absence keeps it off. A rule that holds on every
input, such as a format a parser requires, needs no boundary.

An output can get one of its parts wrong in three ways: write it where it is not owed, leave it empty where it is owed,
or fill it with something wrong, such as a review section that explains why it found nothing or a commit body that
guesses at a cause. The fix that rule 3 looks for first is in the rule that already asks for the part. Give that rule
the condition under which the part is absent, and say where the part stops; where the part is owed and comes out empty
or wrong, sharpen what the rule says the part states. A new rule beside it that says what to write in the part, with no
condition of its own, fires on every input, and one such rule per bad output adds up until every output carries all of
them.

## 5. Redraw a rule that needs a third exception

Each "except" marks an input the rule's wording got wrong. A third one shows that the rule is drawn along the wrong
line: find the condition that separates all the cases at once and state that condition instead. "Translate every string,
except placeholders, except product names, except glossary terms" becomes "Translate the text a user reads, and keep
every token whose form is fixed elsewhere: by a program that matches it, by the product it names, or by a glossary." An
enumeration that is the content itself, such as the supported versions or the reserved words, is a list, not a chain of
exceptions.

## 6. Keep the case out of the text

Case names, check numbers, ticket numbers, and other identifiers that name a past input belong in the record of the
case, which lives outside the instruction (for a skill, outside the installed copy), not in its text. In the instruction
they match the rule to one input, and the agent never meets that input again. An identifier the agent uses to do the
work belongs in the text: a command-line flag, a file name a tool requires, a section of a standard, or a script of the
one repository an `AGENTS.md` serves. An example in the instruction does not reproduce the input of a case either: a
case whose input the instruction quotes tests whether the agent recognizes the example, not whether it follows the rule.

## 7. State each rule once

A rule lives in one section of one instruction; any other place that needs it cites it by name or number and does not
restate its condition. A citation of a rule in another instruction also names that instruction. A restated rule drifts:
the next fix edits one copy, and the agent then reads two rules that disagree. A citation works only for a reader that
has the cited text, so a brief for a subagent that does not load the other instruction tells the subagent to read it.
Where the subagent cannot read the cited instruction, the brief carries the rule and names the section it is copied
from. Before changing a rule in an instruction that such briefs copy from, search for the briefs that name its section,
and update each copy the change affects in the same edit. Before adding a sentence, search the instruction, and the
instructions loaded with it, for its key words. Before writing a prohibition, "never X" or "no other Y", also search for
the rules that produce X or Y: a rule "never log a request body" contradicts a debugging rule that dumps whole requests,
and the two are reconciled in the same edit. A skill's frontmatter description and a final checklist name a rule to make
the agent load or run it, and that naming is a citation.

## 8. Check a change where it should not fire

Before keeping a change to a rule, check it against two inputs besides the one that prompted it: one from another domain
the instruction serves (in an instruction about one domain, another kind of input), where the rule has to fire and still
make sense, and one where it has to stay quiet. A rule that holds on every input (rule 4) has no quiet input, and is
checked on the motivating input and the input where it has to fire. A check on the motivating input alone passes any
rule that matches that case, including one that fires on every input. Where the instruction has regression cases, run
the change on them, and add to them the quiet input, where there is one, and the motivating input, if no case holds it
yet, so the next change is checked against them too. The quiet case checks that the output there is what it would be
without the rule: the item absent where the rule adds one, the action still taken where the rule suppresses one. A limit
on length is not that check (rule 4). With only a few runs per model, allow for noise before calling a difference real.
Where the instruction has no cases, as for a new `CLAUDE.md`, read each input and decide what an agent would do with the
rule and without it. A rewrite that drops an example quoting a case's input (rule 6) may pass fewer of that case's
checks, and that alone is not a regression: judge the rewrite on the cases from other domains or other kinds of input. A
change that fixes only spelling, punctuation, or line wrapping needs no check.

## 9. Review a change without the case

A change prompted by a bad output goes to a fresh reviewer, an agent or a person, who gets the instruction, the change
to it, and each other instruction loaded with it that has rules on what the change is about. For a brief, the reviewer
also gets each instruction the brief cites or copies from, and whatever decides what its subagent can read, such as the
code that starts the subagent or the configuration of its harness. The reviewer does not get the case, or anything that
tells which output failed or why the text changed, such as the case's records and results, the commit message, or the
description of the change: with the case in view, every patch looks justified. For each added or changed sentence, the
reviewer names the class of situations it addresses and two inputs the instruction serves that it applies to. The two
inputs differ from each other, and both lie inside the instruction's scope, because any sentence fits some domain. The
reviewer does not know which input failed, so it may name that input again; the author, who knows, discards such an
input and asks for another. A sentence left without its class, or without two such inputs, is a patch: take it back to
rule 3. So is a sentence that restates a rule already in the instruction or in another instruction the reviewer got,
where rule 7 asks for a citation, or gives a rule its third exception (rule 5); a sentence that gives a rule its missing
boundary (rule 4) is a fix. A reviewer's own suggestion is a new sentence too: before the author takes it as written, it
goes through the same test, put to a reviewer who has seen neither the case nor the reason for the suggestion. After
several rounds of review, re-read the whole section: fixes that each look reasonable can add up to one sentence per
failed case. A deleted or moved sentence needs no class unless it widens a rule, such as a deleted exemption or a
sentence moved into a section read on more tasks; one that does goes through the review above as a change to the rule
it widens.
