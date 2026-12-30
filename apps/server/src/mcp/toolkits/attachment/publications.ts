import { type ChatAttachment, type ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import {
  createDeterministicAttachmentId,
  resolveAttachmentPath,
} from "../../../attachmentStore.ts";
import * as ServerConfig from "../../../config.ts";
import { publicationResultFields } from "../../../documentPublication.ts";
import type { DeliveryFile } from "../../../fileDelivery.ts";
import { unavailable } from "../../threadAccess.ts";

export const Published = Schema.Struct({
  ...publicationResultFields,
  fullSizeBytes: Schema.optionalKey(Schema.Int),
  id: Schema.String,
  name: Schema.String,
  mimeType: Schema.String,
  sizeBytes: Schema.Int,
  fileId: Schema.String,
  version: Schema.Int,
  revisionOf: Schema.optional(Schema.String),
});

const Index = Schema.fromJsonString(
  Schema.Struct({
    threadId: Schema.String,
    entries: Schema.Array(
      Schema.Struct({
        requestId: Schema.optional(Schema.String),
        fingerprint: Schema.String,
        messageId: Schema.optional(Schema.String),
        sourcePath: Schema.optional(Schema.String),
        scope: Schema.String,
        file: Published,
      }),
    ),
  }),
);
const encode = Schema.encodeEffect(Index);
const decode = Schema.decodeEffect(Index);

export const publications = Effect.fn("publications")(function* (threadId: ThreadId) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const key = createDeterministicAttachmentId(threadId, threadId);
  if (!key) return yield* unavailable();
  const dir = path.join(config.stateDir, "attachment-versions");
  const index = path.join(dir, key + ".json");
  const data = (yield* fs.exists(index))
    ? yield* decode(yield* fs.readFileString(index))
    : { threadId, entries: [] };
  if (data.threadId !== threadId) return yield* unavailable();
  const current = new Map(data.entries.map((entry) => [entry.file.fileId, entry]));
  const candidates = (kind: string) =>
    [...current.values()]
      .filter(({ file }) => path.extname(file.name).slice(1).toLowerCase() === kind)
      .map(({ scope, file }) => ({
        title: file.name,
        scope,
        fileId: file.fileId,
        publishTool: "seszat_attachment_publish" as const,
        revisionId: file.id,
        version: file.version,
      }));
  const append = (entry: (typeof Index.Type)["entries"][number]) =>
    Effect.gen(function* () {
      const encoded = yield* encode({ threadId, entries: [...data.entries, entry] });
      yield* fs.makeDirectory(dir, { recursive: true });
      yield* fs.writeFileString(index + ".tmp", encoded);
      yield* fs.rename(index + ".tmp", index);
    }).pipe(Effect.mapError(unavailable));
  // Only an explicit, authorized capture can reach this point. Keep the verified bytes, never
  // a mutable link to the source named in the answer. Thread purge removes these retry sources.
  const retain = (pending: ChatAttachment) =>
    Effect.gen(function* () {
      const source = resolveAttachmentPath({
        attachmentsDir: config.attachmentsDir,
        attachment: pending,
      });
      if (!source) return undefined;
      const directory = path.join(dir, key, pending.id);
      yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
      const target = path.join(directory, path.basename(pending.name));
      yield* fs.link(source, target);
      return target;
    }).pipe(Effect.orElseSucceed(() => undefined));
  const deliveryFile = ({
    file,
    sourcePath,
    messageId,
  }: (typeof data.entries)[number]): DeliveryFile => ({
    ...file,
    sourcePath,
    messageId,
    previous: () => {
      const entry = data.entries.find(
        ({ file: base }) => base.id === file.revisionOf && base.fileId === file.fileId,
      );
      return entry && deliveryFile(entry);
    },
  });
  return { entries: data.entries, candidates, append, retain, deliveryFile };
}, Effect.mapError(unavailable));
