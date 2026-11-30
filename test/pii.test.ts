import { describe, expect, it } from "vitest";
import {
  AesGcmWrapper,
  checkShredChain,
  ErasureVerifier,
  GENESIS_HASH,
  NoErasureRecordError,
  PiiAnonymizer,
  PiiEventStore,
  Repository,
  SubjectExporter,
  shredRecordHash,
  WrappedKeyRing,
} from "../src/core/index.js";
import { MemoryErasureLedger, MemoryKeyRing, MemoryStore } from "../src/memstore/index.js";
import { newUser, User } from "./fixtures.js";

function setup() {
  const raw = new MemoryStore();
  const keys = new MemoryKeyRing();
  const ledger = new MemoryErasureLedger();
  const store = new PiiEventStore(raw, User.events, new PiiAnonymizer(keys), { ledger });
  const repo = new Repository(store, User);
  return { raw, keys, ledger, store, repo };
}

describe("PII crypto-shredding", () => {
  it("seals at rest, opens on read, and forgets on erasure", async () => {
    const { raw, keys, repo, store } = setup();
    const piiId = crypto.randomUUID();
    const u = newUser();
    u.register("ann@x.io", "Ann", piiId);
    await repo.save(u);

    const [stored] = await raw.load(u.id);
    expect(JSON.stringify(stored!.payload)).not.toContain("ann@x.io");
    expect(stored!.piiFields).toEqual({ payload: ["email", "name"] });
    expect((await repo.load(u.id)).email).toBe("ann@x.io");
    expect(await keys.get(piiId)).not.toBeNull();

    const again = await repo.load(u.id);
    again.requestErasure(piiId);
    await repo.save(again);
    expect(await keys.get(piiId)).toBeNull();

    const events = await store.load(u.id);
    expect(events[0]!.piiUnrecoverable).toBe(true);
    // replay no longer yields the original email — it is ciphertext now
    expect((await repo.load(u.id)).email).not.toBe("ann@x.io");
  });

  it("leaves events without a piiId untouched", async () => {
    const { raw, repo } = setup();
    const u = newUser();
    u.register("plain@x.io", "Plain");
    await repo.save(u);
    expect((await raw.load(u.id))[0]!.payload.email).toBe("plain@x.io");
  });

  it("is byte-compatible with Go's AES-GCM layout (nonce||ct||tag, base64)", async () => {
    const { raw, keys, repo } = setup();
    const piiId = crypto.randomUUID();
    const u = newUser();
    u.register("ann@x.io", "Ann", piiId);
    await repo.save(u);
    const blob = Buffer.from((await raw.load(u.id))[0]!.payload.email, "base64");
    // 12 nonce + 16 tag + JSON.stringify("ann@x.io") (10 bytes)
    expect(blob.length).toBe(12 + 16 + 10);
    expect(await keys.get(piiId)).toHaveLength(32);
  });
});

describe("DSAR export", () => {
  it("groups per aggregate and renders stable snake_case JSON", async () => {
    const { repo, store } = setup();
    const piiId = crypto.randomUUID();
    const a = newUser();
    a.register("ann@x.io", "Ann", piiId);
    a.changeEmail("ann2@x.io", piiId);
    const b = newUser();
    b.register("ann@y.io", "Ann", piiId);
    await repo.save(a);
    await repo.save(b);

    const exporter = new SubjectExporter(store);
    const x = await exporter.export(piiId);
    expect(x.aggregates.map((g) => g.events.length)).toEqual([2, 1]);

    const doc = JSON.parse(await exporter.exportJson(piiId));
    expect(doc.pii_id).toBe(piiId);
    expect(doc.aggregates[0].events[1]).toMatchObject({
      name: "user.email_changed",
      aggregate_version: 2,
      pii_unrecoverable: false,
      payload: { email: "ann2@x.io" },
    });
  });
});

describe("erasure ledger", () => {
  it("chains hashes and verifies erasure end to end", async () => {
    const { repo, store, keys, ledger } = setup();
    const piiId = crypto.randomUUID();
    const u = newUser();
    u.register("ann@x.io", "Ann", piiId);
    await repo.save(u);

    const verifier = new ErasureVerifier(store, keys, ledger);
    await expect(verifier.verify(piiId)).rejects.toBeInstanceOf(NoErasureRecordError);

    u.requestErasure(piiId);
    await repo.save(u);
    const proof = await verifier.verify(piiId);
    expect(proof).toMatchObject({ keyForgotten: true, eventsUnrecoverable: true });
    expect(proof.erasures).toHaveLength(1);
  });

  it("detects tampering", async () => {
    const ledger = new MemoryErasureLedger();
    const t = new Date("2024-05-05T10:00:00Z");
    await ledger.append(crypto.randomUUID(), t, 1);
    await ledger.append(crypto.randomUUID(), t, 2);
    const entries = await ledger.entries();
    expect(entries[0]!.prevHash).toBe(GENESIS_HASH);
    await checkShredChain(entries);

    entries[0]!.originGlobalId = 99;
    await expect(checkShredChain(entries)).rejects.toThrow(/record 0: Hash mismatch/);
  });

  it("hash matches the Go reference layout", async () => {
    // sha256(32 zero bytes || 16 zero bytes || 8 zero bytes || 8 zero bytes) — epoch time, nil pii, id 0
    const h = await shredRecordHash(
      GENESIS_HASH,
      "00000000-0000-0000-0000-000000000000",
      new Date(0),
      0,
    );
    const expected = Buffer.from(
      await crypto.subtle.digest("SHA-256", new Uint8Array(64)),
    ).toString("hex");
    expect(h).toBe(expected);
  });

  it("serializes concurrent appends into one linear chain", async () => {
    const ledger = new MemoryErasureLedger();
    await Promise.all(
      Array.from({ length: 20 }, (_, i) => ledger.append(crypto.randomUUID(), new Date(), i)),
    );
    await checkShredChain(await ledger.entries());
  });
});

describe("WrappedKeyRing", () => {
  const master = (n: number) => crypto.getRandomValues(new Uint8Array(n));

  it("never stores plaintext keys and rotates the KEK", async () => {
    const under = new MemoryKeyRing();
    const w1 = await AesGcmWrapper.create(master(32));
    const w2 = await AesGcmWrapper.create(master(32));
    const ring = new WrappedKeyRing(under, w1);

    const piiId = crypto.randomUUID();
    const key = crypto.getRandomValues(new Uint8Array(32));
    await ring.put(piiId, key);
    expect(await under.get(piiId)).not.toEqual(key);
    expect(await ring.get(piiId)).toEqual(key);

    await ring.rotate(w2);
    expect(await ring.get(piiId)).toEqual(key);
    expect(ring.wrapper).toBe(w2);
    await expect(new WrappedKeyRing(under, w1).get(piiId)).rejects.toThrow(/rotate first/);

    await ring.forget(piiId);
    expect(await ring.get(piiId)).toBeNull();
  });

  it("rejects bad master keys and tampered blobs", async () => {
    await expect(AesGcmWrapper.create(new Uint8Array(5))).rejects.toThrow(/16, 24 or 32/);
    const w = await AesGcmWrapper.create(master(16), "kek-1");
    const wrapped = await w.wrap(new Uint8Array(32));
    wrapped[wrapped.length - 1]! ^= 1;
    await expect(w.unwrap(wrapped)).rejects.toThrow();
    expect(w.label()).toBe("kek-1");
  });

  it("works as the KeyRing behind PiiEventStore", async () => {
    const keys = new WrappedKeyRing(new MemoryKeyRing(), await AesGcmWrapper.create(master(32)));
    const store = new PiiEventStore(new MemoryStore(), User.events, new PiiAnonymizer(keys));
    const repo = new Repository(store, User);
    const u = newUser();
    u.register("ann@x.io", "Ann", crypto.randomUUID());
    await repo.save(u);
    expect((await repo.load(u.id)).email).toBe("ann@x.io");
  });
});
