import { afterAll, describe, expect, it } from "vitest";
import { createApp } from "../examples/hono/app.js";
import { MemoryKeyRing, MemoryStore } from "../src/memstore/index.js";

describe("hono example", () => {
  const store = new MemoryStore();
  const app = createApp({ store, keys: new MemoryKeyRing() });
  afterAll(() => app.stop());

  const json = (body: unknown, headers: Record<string, string> = {}) => ({
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  });

  it("registers (read-your-writes), updates, validates and encrypts at rest", async () => {
    const res = await app.request("/users", json({ email: "ann@x.io", name: "Ann" }));
    expect(res.status).toBe(201);
    const user = (await res.json()) as { id: string; email: string; version: number };
    expect(user).toMatchObject({ email: "ann@x.io", version: 1 });

    const put = await app.request(`/users/${user.id}/email`, {
      ...json({ email: "ann2@x.io" }),
      method: "PUT",
    });
    expect(await put.json()).toMatchObject({ email: "ann2@x.io", version: 2 });

    expect((await app.request(`/users/${user.id}`)).status).toBe(200);
    expect((await app.request("/users/nope")).status).toBe(404);
    expect((await app.request("/users", json({ email: "bad", name: "x" }))).status).toBe(422);
    const missing = await app.request(`/users/${crypto.randomUUID()}/email`, {
      ...json({ email: "a@b.c" }),
      method: "PUT",
    });
    expect(missing.status).toBe(404); // AggregateNotFoundError → 404 via EsError.status

    const raw = await store.load(user.id);
    expect(JSON.stringify(raw)).not.toContain("ann@x.io");
  });

  it("scopes by tenant header", async () => {
    const res = await app.request(
      "/users",
      json({ email: "t@x.io", name: "T" }, { "x-tenant-id": crypto.randomUUID() }),
    );
    const { id } = (await res.json()) as { id: string };
    const other = await app.request(`/users/${id}/email`, {
      ...json({ email: "evil@x.io" }, { "x-tenant-id": crypto.randomUUID() }),
      method: "PUT",
    });
    expect(other.status).toBe(404);
  });
});
