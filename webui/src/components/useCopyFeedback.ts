import { useCallback, useEffect, useRef, useState } from "react";

export interface CopyFeedbackState {
  activeKey: string | null;
  status: "copied" | "failed" | null;
  triggerCopy: (key: string, text: string) => Promise<void>;
}

const COPY_FEEDBACK_DURATION_MS = 1600;

/** Manages transient `"copied"` / `"failed"` button feedback with automatic timer cleanup. */
export function useCopyFeedback(copyFn: (text: string) => Promise<boolean>): CopyFeedbackState {
  const [activeKey, setActiveKey] = useState<string | null>(null);
  const [status, setStatus] = useState<"copied" | "failed" | null>(null);
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const mountedRef = useRef(true);
  const seqRef = useRef(0);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      seqRef.current += 1;
      if (timerRef.current !== null) {
        clearTimeout(timerRef.current);
        timerRef.current = null;
      }
    };
  }, []);

  const triggerCopy = useCallback(
    async (key: string, text: string): Promise<void> => {
      seqRef.current += 1;
      const seq = seqRef.current;

      let ok = false;
      try {
        ok = await copyFn(text);
      } catch {
        ok = false;
      }
      if (!mountedRef.current || seq !== seqRef.current) {
        return;
      }
      if (timerRef.current !== null) {
        clearTimeout(timerRef.current);
      }
      setActiveKey(key);
      setStatus(ok ? "copied" : "failed");
      timerRef.current = setTimeout(() => {
        timerRef.current = null;
        if (mountedRef.current && seq === seqRef.current) {
          setActiveKey(null);
          setStatus(null);
        }
      }, COPY_FEEDBACK_DURATION_MS);
    },
    [copyFn],
  );

  return { activeKey, status, triggerCopy };
}
