import { ProoflineError, type Transport } from "./transport.js";

/** Strings in tool results remain untrusted; structuredContent is server-owned JSON. */
export interface KnowledgeResult {
  content: { type: "text"; text: string }[];
  structuredContent?: Record<string, unknown>;
  isError?: boolean;
}

/** Selects one authorized organization for this call only. */
export interface McpTarget {
  organization_id?: string;
}

export interface RepositoryKnowledge extends McpTarget {
  repository: string;
  commit?: string;
}

const PROTOCOL = "2025-11-25";

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function refused(): ProoflineError {
  return new ProoflineError(
    0,
    "urn:proofline:sdk:mcp",
    "Invalid or refused MCP response",
  );
}

/**
 * Creates an incremental SSE decoder for one expected JSON-RPC response.
 *
 * It processes complete lines as chunks arrive and stops as soon as the
 * expected response ID is received. Incomplete events are discarded at EOF.
 */
function sseDecoder(expectedId: number) {
  let buffer = "";
  let data: string[] = [];
  let matched: unknown;
  let swallowLf = false;

  const processLine = (line: string) => {
    if (line === "") {
      if (data.length > 0) {
        const message = data.join("\n");

        try {
          const value: unknown = JSON.parse(message);

          if (
            object(value) &&
            value.jsonrpc === "2.0" &&
            value.id === expectedId &&
            !("method" in value)
          ) {
            matched = value;
          }
        } catch {
          // Ignore malformed SSE messages and continue looking.
        }
      }

      data = [];
      return;
    }

    // Lines beginning with ":" are SSE comments.
    if (line.startsWith(":")) return;

    const separator = line.indexOf(":");
    const field = separator === -1 ? line : line.slice(0, separator);
    let value = separator === -1 ? "" : line.slice(separator + 1);

    // SSE removes at most one leading space after the colon.
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }

    if (field === "data") {
      data.push(value);
    }
  };

  return (
    chunk: string,
    _headers: Headers,
    final: boolean,
  ): { done: boolean; value?: unknown } => {
    if (matched !== undefined) {
      return { done: true, value: matched };
    }

    buffer += chunk;

    let start = 0;
    if (swallowLf) {
      if (buffer.startsWith("\n")) start = 1;
      swallowLf = false;
    }

    for (;;) {
      const cr = buffer.indexOf("\r", start);
      const lf = buffer.indexOf("\n", start);
      const separator = cr === -1 ? lf : lf === -1 ? cr : Math.min(cr, lf);
      if (separator === -1) break;

      processLine(buffer.slice(start, separator));

      if (matched !== undefined) {
        return { done: true, value: matched };
      }

      if (buffer[separator] === "\r") {
        start = separator + 1;
        if (buffer[start] === "\n") start += 1;
        else if (start === buffer.length && !final) swallowLf = true;
      } else {
        start = separator + 1;
      }
    }

    buffer = buffer.slice(start);

    // EOF does not dispatch an event without a terminating blank line.
    // Discard any remaining incomplete line and event data.
    if (final) {
      buffer = "";
      data = [];
    }

    return { done: false };
  };
}

function envelope(value: unknown, id: number): Record<string, unknown> {
  if (
    !object(value) ||
    value.jsonrpc !== "2.0" ||
    value.id !== id ||
    "error" in value ||
    !object(value.result)
  ) {
    throw refused();
  }

  return value.result;
}

/** Typed knowledge operations over Proofline's stateless MCP endpoint. Calls never retry. */
export class McpTools {
  constructor(private readonly transport: Transport) {}

  protected async call(name: string, args: object): Promise<KnowledgeResult> {
    // Bind the per-call target before protocol negotiation yields to the caller.
    const callArguments = { ...args };

    const invoke = (
      body: object,
      phase: "initialize" | "notification" | "call",
    ) => {
      const expectedId = phase === "initialize" ? 1 : 2;

      return this.transport.request<unknown>(
        "POST",
        "/mcp",
        {},
        undefined,
        body,
        (text, headers) => {
          if (phase === "notification") {
            if (text !== "") throw refused();
            return undefined;
          }

          const contentType = headers
            .get("content-type")
            ?.split(";")[0]
            ?.trim()
            .toLowerCase();

          if (contentType === "application/json") {
            return JSON.parse(text) as unknown;
          }

          if (contentType !== "text/event-stream") {
            throw refused();
          }

          // SSE responses are decoded incrementally by the transport.
          throw refused();
        },
        "application/json, text/event-stream",
        phase,
        phase === "notification" ? undefined : sseDecoder(expectedId),
      );
    };

    const initialized = envelope(
      await invoke(
        {
          jsonrpc: "2.0",
          id: 1,
          method: "initialize",
          params: {
            protocolVersion: PROTOCOL,
            capabilities: {},
            clientInfo: { name: "proofline-typescript", version: "1" },
          },
        },
        "initialize",
      ),
      1,
    );

    if (initialized.protocolVersion !== PROTOCOL) {
      throw refused();
    }

    await invoke(
      { jsonrpc: "2.0", method: "notifications/initialized" },
      "notification",
    );

    const result = envelope(
      await invoke(
        {
          jsonrpc: "2.0",
          id: 2,
          method: "tools/call",
          params: { name, arguments: callArguments },
        },
        "call",
      ),
      2,
    );

    if (
      !Array.isArray(result.content) ||
      result.content.some(
        (item: unknown) =>
          !object(item) ||
          item.type !== "text" ||
          typeof item.text !== "string",
      ) ||
      (result.isError !== undefined && typeof result.isError !== "boolean") ||
      (result.structuredContent !== undefined &&
        !object(result.structuredContent))
    ) {
      throw refused();
    }

    return result as unknown as KnowledgeResult;
  }
}

/** Discover the organizations currently authorized for this MCP credential. */
export class McpClient extends McpTools {
  listOrganizations(): Promise<KnowledgeResult> {
    return this.call("list_organizations", {});
  }
}
