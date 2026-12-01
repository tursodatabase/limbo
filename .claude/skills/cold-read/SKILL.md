---
name: cold-read
description: Check whether the intended reader of a written thing (a page, artifact, slide deck, poster, PR description, doc, announcement) comes away understanding it, by giving it to a fresh reader with no context and comparing their teach-back with the facts. Use before sharing anything written for other people.
---

# Cold read

A cold read tests whether the intended reader understands the thing, not whether its text is clear. Clear sentences can still leave a reader unable to say what the thing is for. The test is a teach-back: a fresh reader explains it back, and you compare that with the facts.

## 1. Write down the target before you brief

Write two lines:

- **Audience:** who will read it and what they already know. Example: "a teammate on another team who hasn't seen these pull requests."
- **Must know afterwards:** the facts they must be able to state. Example: "what each pull request makes work, what it costs, and when it must be deleted."

If you can't write the second line, the thing isn't ready for a cold read. Decide what it is for first.

## 2. Give the reader what the audience sees

- A web page, artifact or slide deck: screenshots of the rendered page, at the width it was designed for (a fixed-width poster needs a viewport at least that wide) and at the sizes the audience will use. Never the source. For a page with tabs or other states, screenshot each one the audience must use. Look at every screenshot yourself before you hand it over: a cut-off column or a missing tab makes the reader fail for a reason the audience never sees.
- A PR description, issue or message: the text exactly as it will be posted. Markdown source is fine.
- A document: the document itself, as exported or published.

Add supporting material only if the audience will have it too. A PR reviewer has the diff; a reader of a launch post does not.

Use a fresh reader: a new agent with no access to the conversation, the repository or your notes. Every round uses a new one, because a reader who has seen an earlier draft is no longer cold.

## 3. The reader's brief

Use this brief, filled in, on every round. Don't trim it.

> You are [audience]. You have not seen this before and you have nothing else to go on. Read only the material you are given: [list of files or screenshots].
>
> 1. **Elements.** List every visible element: each heading, widget, chip, badge, color, icon, table column, chart, link and button. For each, say what it is for. If you can't tell, say "unclear" and say what you guessed.
> 2. **Phrases.** Quote every phrase that a person wouldn't say out loud to a colleague: jargon, invented terms, abbreviations, vague claims. Give the plain version next to each.
> 3. **Questions.** List what you would have to ask the author before you could act on this.
> 4. **Teach-back.** Explain the whole thing back in your own words, as you would to a colleague in two minutes: [the "must know" items, phrased as questions].
>
> Be impatient and literal. Don't be polite and don't suggest additions.

## 4. Grade it

Compare the teach-back with the facts yourself. Anything wrong or missing in it is a failure, even if the reader raised no complaint. A reader who misunderstood something often doesn't know it.

The reader always finds something, so a long list of findings does not mean the thing failed. It fails if any of these is true:

- The teach-back gets a must-know fact wrong or leaves it out.
- An element is "unclear" and a must-know fact depends on it.
- A heading or label is framing or a metaphor that the reader had to translate ("Hypothesis" for "what the change does", "Where can they meet?" for "where the two types are compared"). Readers skim headings, so a heading must say literally what its section holds.

Sort the rest:

- A question that asks for more than the must-know facts (a reviewer's question about the design, a request for more evidence) is not a comprehension failure. If it is a fair question, answer it in the thing or leave it for the review.
- A phrase in body text matters if the reader glossed it wrongly or it blocked the teach-back. Jargon the audience knows is fine.

Fix the failures first, then elements marked "unclear", then wrong glosses.

## 5. Fix each finding

For each finding pick one action and write it down next to it:

- **Delete** the element or sentence. Prefer this when the audience doesn't need it.
- **Redesign** it so it explains itself: a label that says what a number measures, a heading phrased as the question its section answers, an example instead of a definition.
- **Reword** it in the plain version.

Adding a caption, legend, footnote or extra note to explain an element is not a fix. If an element needs a legend, redesign it or delete it.

## 6. Done

Run a new round with a new reader. The thing is done when a new reader's round passes every check in step 4. Don't share it before then.

If two rounds in a row fail on the same point, the problem is the content, not the wording: go back to step 1 and decide what the thing is for.
