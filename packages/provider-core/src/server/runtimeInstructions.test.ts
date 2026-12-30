import { assert, it } from "vite-plus/test";

import { buildRuntimeInstructions, buildSessionSystemPrompt } from "./runtimeInstructions.ts";

it("keeps independent work in scope after PR handoff in both prompt paths", () => {
  for (const prompt of [
    buildSessionSystemPrompt(undefined),
    buildRuntimeInstructions({ harness: "test" }),
  ]) {
    assert.match(prompt, /do not wait for it or watch it/i);
    assert.match(prompt, /continue work already requested in this thread/i);
    assert.match(prompt, /end your turn when no such work remains/i);
    assert.notMatch(prompt, /otherwise end your turn|watch it: end your turn/i);
  }
});

it("distinguishes an attachment from confirmed storage with either owner prompt path", () => {
  for (const sessionCarriesInstructions of [true, false]) {
    const prompt = buildRuntimeInstructions({ harness: "test", sessionCarriesInstructions });
    assert.match(prompt, /seszat_document_list.*latest revisionId as revisionOf/);
    assert.match(prompt, /Only delivery.state confirmed.*temporary local access/);
    assert.notMatch(prompt, /Link every other file/);
  }
});
