import { afterEach, describe, expect, it, vi } from "vitest";
import { copyToClipboard } from "../../src/utils/clipboard";

describe("copyToClipboard", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    document.body.innerHTML = "";
  });

  it("uses navigator.clipboard.writeText when available", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal("navigator", { clipboard: { writeText } });

    const ok = await copyToClipboard("magnet:?xt=urn:btih:1234");
    expect(ok).toBe(true);
    expect(writeText).toHaveBeenCalledWith("magnet:?xt=urn:btih:1234");
  });

  it("falls back to hidden textarea + execCommand when navigator.clipboard is undefined (plain HTTP) and restores prior focus", async () => {
    vi.stubGlobal("navigator", {});
    const triggerButton = document.createElement("button");
    document.body.appendChild(triggerButton);
    triggerButton.focus();
    expect(document.activeElement).toBe(triggerButton);

    let capturedValue: string | null = null;
    const execCommand = vi.fn(() => {
      const active = document.activeElement;
      if (active instanceof HTMLTextAreaElement) {
        capturedValue = active.value;
      }
      return true;
    });
    Object.defineProperty(document, "execCommand", {
      value: execCommand,
      configurable: true,
      writable: true,
    });

    const ok = await copyToClipboard("hash-value");
    expect(ok).toBe(true);
    expect(execCommand).toHaveBeenCalledWith("copy");
    expect(capturedValue).toBe("hash-value");
    expect(document.querySelectorAll("textarea")).toHaveLength(0);
    expect(document.activeElement).toBe(triggerButton);
  });

  it("cleans up temporary textarea even when execCommand throws and returns false cleanly", async () => {
    vi.stubGlobal("navigator", {
      clipboard: {
        writeText: vi.fn().mockRejectedValue(new Error("NotAllowedError")),
      },
    });
    const execCommand = vi.fn(() => {
      throw new Error("execCommand failed");
    });
    Object.defineProperty(document, "execCommand", {
      value: execCommand,
      configurable: true,
      writable: true,
    });

    const ok = await copyToClipboard("secret");
    expect(ok).toBe(false);
    expect(document.querySelectorAll("textarea")).toHaveLength(0);
  });

  it("returns false cleanly when both clipboard API and execCommand fail", async () => {
    vi.stubGlobal("navigator", {});
    Object.defineProperty(document, "execCommand", {
      value: vi.fn().mockReturnValue(false),
      configurable: true,
      writable: true,
    });

    const ok = await copyToClipboard("fallback-fail");
    expect(ok).toBe(false);
    expect(document.querySelectorAll("textarea")).toHaveLength(0);
  });
});
