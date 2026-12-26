import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiError, api } from "./api.js";

afterEach(() => vi.unstubAllGlobals());

describe("API client", () => {
  it("uses the configured base URL and parses successful JSON responses", async () => {
    const fetchMock = vi.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({ status: "healthy" }),
    });
    vi.stubGlobal("fetch", fetchMock);

    await expect(api.queues()).resolves.toEqual({ status: "healthy" });
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringMatching(/\/monitoring\/queues$/),
      expect.objectContaining({ headers: expect.objectContaining({ Accept: "application/json" }) }),
    );
  });

  it("preserves backend status and detail for HTTP errors", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({
      ok: false,
      status: 409,
      json: async () => ({ detail: "Task cannot be cancelled in its current state" }),
    }));

    await expect(api.cancelTask("task/1")).rejects.toMatchObject({
      name: "ApiError",
      status: 409,
      message: "Task cannot be cancelled in its current state",
    });
  });

  it("preserves 404 details from dead-letter actions", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({
      ok: false,
      status: 404,
      json: async () => ({ detail: "Dead-letter task not found" }),
    }));

    await expect(api.retryDeadLetter("missing")).rejects.toMatchObject({
      status: 404,
      message: "Dead-letter task not found",
    });
  });

  it("adds the idempotency header and reports network failures explicitly", async () => {
    const fetchMock = vi.fn()
      .mockResolvedValueOnce({ ok: true, status: 201, json: async () => ({ task_id: "new" }) })
      .mockRejectedValueOnce(new TypeError("offline"));
    vi.stubGlobal("fetch", fetchMock);

    await api.createTask({ name: "alpha" }, "request-key");
    expect(fetchMock.mock.calls[0][1].headers["Idempotency-Key"]).toBe("request-key");
    await expect(api.tasks()).rejects.toMatchObject({
      name: "ApiError",
      status: 0,
      message: expect.stringContaining("Unable to reach the backend"),
    });
    expect(ApiError).toBeDefined();
  });
});
