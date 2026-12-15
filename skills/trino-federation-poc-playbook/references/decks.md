# Aligning customer decks with the report

## Workflow
1. Locate the decks the customer will actually see (ask; they may live outside the repo). Never copy them into the
   repo or commit them.
2. Extract all text including speaker notes (a slide-text script or python-pptx); list slide by slide:
   current text -> report value, with the report section. Flag claims the report does not support (e.g. gains
   attributed to a "latest release" when the report measured tuning on one release). STOP for approval.
3. Edit in place with python-pptx, replacing text inside existing runs (fonts, sizes and colours stay); every
   replacement must match exactly once or the script stops. Beware replacements whose new text contains the old
   text (scan forward after each replacement, or the loop never ends).
4. Save as new versioned files next to the originals; refuse to overwrite.
5. Render (soffice -> PDF -> pdftoppm) every changed slide and check fit. Text boxes with normAutofit shrink silently:
   compare against the original render; fix by shortening text, or by enlarging an invisible text box inside its
   visible panel - never by lowering the font below the deck's own sizes.
6. Grep slides and notes for stale phrases (old dates, old percentages, release claims) and run the neutral-name check
   on the extracted text.

## Content rules
- Every number from the report, with its conditions; derived figures labelled "derived from the report" or left out.
- Engines that read a lake copy are labelled so (not "federated").
- Keep the deck's layout, order and style; add evidence to an existing row rather than overflowing a table.
