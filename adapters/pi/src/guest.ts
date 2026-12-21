import { StringEnum } from "@earendil-works/pi-ai";
import { Type } from "typebox";
import type { GuestId, ToolInfo } from "./client.ts";

export const GUESTS = {
	steel: { name: "Steel", source: "Steel Scheme", format: "scheme", reader: "files/read" },
	monty: { name: "Monty", source: "Monty (Python subset)", format: "python", reader: "files.read" },
	janet: { name: "Janet", source: "Janet", format: "janet", reader: "files/read" },
} as const satisfies Record<GuestId | "janet", object>;

// Use the provider's wording, not its wire-only fields or validation rules.
function sourceFields(info?: ToolInfo) {
	const fields = info?.inputSchema.properties;
	return {
		code: Type.Optional(Type.String({ maxLength: 262_144, description: fields?.code?.description ?? "Required for eval: guest source." })),
		inputs: Type.Optional(Type.Record(Type.String(), Type.String(), { description: fields?.inputs?.description ?? "Eval-only literal strings." })),
		name: Type.Optional(Type.String({ maxLength: 1024, description: "Binding name for inspect; required for describe." })),
		query: Type.Optional(Type.String({ maxLength: 4096, description: "Search text." })),
	};
}

export function replParameters(info?: ToolInfo) {
	return Type.Object({
		op: StringEnum(["eval", "inspect", "search", "describe", "history", "reset", "close"] as const),
		...sourceFields(info),
		origin: Type.Optional(StringEnum(["user", "all"] as const)),
		id: Type.Optional(Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER, description: "History submission id." })),
		offset: Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER })),
		limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 50 })),
	}, { additionalProperties: false });
}

export function workerParameters(info: ToolInfo) {
	return Type.Object({
		op: StringEnum(["eval", "inspect", "search", "describe"] as const),
		...sourceFields(info),
	}, { additionalProperties: false });
}
