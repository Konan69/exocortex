import { Schema } from "effect"

const describe = (cause: unknown) => (cause instanceof Error ? cause.message : String(cause))

export class MissingTenant extends Schema.TaggedError<MissingTenant, { readonly brand: unique symbol }>()("MissingTenant", {}) {
  override get message() {
    return "EXO_TENANT is not set. Every read index belongs to one tenant. Fix: set EXO_TENANT to the tenant whose corpus you read"
  }
}

export class IndexNotPublished extends Schema.TaggedError<IndexNotPublished, { readonly brand: unique symbol }>()("IndexNotPublished", {
  generation: Schema.optional(Schema.String),
}) {
  override get message() {
    const which = this.generation === undefined ? "the active generation" : `generation ${this.generation}`
    return `No read index is published for ${which}. Fix: run exo ingest or exo activate, or pass a generation that was published`
  }
}

export class GenerationMismatch extends Schema.TaggedError<GenerationMismatch, { readonly brand: unique symbol }>()("GenerationMismatch", {
  requested: Schema.String,
  active: Schema.String,
}) {
  override get message() {
    return `Requested generation ${this.requested}, but the published index holds generation ${this.active}`
  }
}

export class DocumentNotFound extends Schema.TaggedError<DocumentNotFound, { readonly brand: unique symbol }>()("DocumentNotFound", {
  documentId: Schema.String,
}) {
  override get message() {
    return `No document ${this.documentId} in this generation`
  }
}

export class ClaimNotInScope extends Schema.TaggedError<ClaimNotInScope, { readonly brand: unique symbol }>()("ClaimNotInScope", {
  claimId: Schema.String,
}) {
  override get message() {
    return `No claim ${this.claimId} in scope`
  }
}

export class EntityNotInScope extends Schema.TaggedError<EntityNotInScope, { readonly brand: unique symbol }>()("EntityNotInScope", {
  entity: Schema.String,
}) {
  override get message() {
    return `No entity named ${this.entity} in scope`
  }
}

export class OffsetOutsideSource extends Schema.TaggedError<OffsetOutsideSource, { readonly brand: unique symbol }>()("OffsetOutsideSource", {
  documentId: Schema.String,
  offset: Schema.Int,
  length: Schema.Int,
}) {
  override get message() {
    return `Offset ${this.offset} is outside ${this.documentId}, which is ${this.length} characters long`
  }
}

export class EvidenceDrift extends Schema.TaggedError<EvidenceDrift, { readonly brand: unique symbol }>()("EvidenceDrift", {
  claimId: Schema.String,
}) {
  override get message() {
    return `Evidence for claim ${this.claimId} no longer matches its original source`
  }
}

export class VectorsNotEmbedded extends Schema.TaggedError<VectorsNotEmbedded, { readonly brand: unique symbol }>()("VectorsNotEmbedded", {}) {
  override get message() {
    return "This generation has no published vectors. Fix: run exo embed"
  }
}

export class VectorCoverageMismatch extends Schema.TaggedError<VectorCoverageMismatch, { readonly brand: unique symbol }>()("VectorCoverageMismatch", {
  documents: Schema.Int,
  claims: Schema.Int,
}) {
  override get message() {
    return `Published vectors cover ${this.documents} documents and ${this.claims} claims, which does not match this generation. Fix: run exo embed`
  }
}

export class RetrievalUnavailable extends Schema.TaggedError<RetrievalUnavailable, { readonly brand: unique symbol }>()("RetrievalUnavailable", {
  reason: Schema.String,
  cause: Schema.Defect(),
}) {
  override get message() {
    return `${this.reason}: ${describe(this.cause)}`
  }
}

export class InvalidPattern extends Schema.TaggedError<InvalidPattern, { readonly brand: unique symbol }>()("InvalidPattern", {
  pattern: Schema.String,
  reason: Schema.String,
}) {
  override get message() {
    return `Pattern ${JSON.stringify(this.pattern)} is invalid: ${this.reason}`
  }
}

export const ReadErrorSchema = Schema.Union([
  MissingTenant,
  IndexNotPublished,
  GenerationMismatch,
  DocumentNotFound,
  ClaimNotInScope,
  EntityNotInScope,
  OffsetOutsideSource,
  EvidenceDrift,
  VectorsNotEmbedded,
  VectorCoverageMismatch,
  RetrievalUnavailable,
  InvalidPattern,
])
export type ReadError = typeof ReadErrorSchema.Type
