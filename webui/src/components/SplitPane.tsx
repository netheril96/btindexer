import {
  type CSSProperties,
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent as ReactPointerEvent,
  type ReactElement,
  type ReactNode,
  useRef,
} from "react";
import { MAX_SPLIT_RATIO, MIN_SPLIT_RATIO, clampSplitRatio } from "../state/preferences";

const KEYBOARD_STEP = 0.03;

export interface SplitPaneProps {
  ratio: number;
  onRatioChange: (nextRatio: number) => void;
  left: ReactNode;
  right: ReactNode;
}

export function SplitPane({ ratio, onRatioChange, left, right }: SplitPaneProps): ReactElement {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const draggingRef = useRef(false);

  const clampedRatio = clampSplitRatio(ratio);
  const paneStyle = {
    "--split-ratio": `${(clampedRatio * 100).toFixed(2)}%`,
  } as CSSProperties;

  const updateFromPointer = (clientX: number): void => {
    const container = containerRef.current;
    if (container === null) {
      return;
    }
    const rect = container.getBoundingClientRect();
    if (rect.width <= 0) {
      return;
    }
    onRatioChange(clampSplitRatio((clientX - rect.left) / rect.width));
  };

  const handlePointerDown = (event: ReactPointerEvent<HTMLDivElement>): void => {
    if (event.button !== 0) {
      return;
    }
    draggingRef.current = true;
    event.currentTarget.setPointerCapture?.(event.pointerId);
    updateFromPointer(event.clientX);
  };

  const handlePointerMove = (event: ReactPointerEvent<HTMLDivElement>): void => {
    if (!draggingRef.current) {
      return;
    }
    updateFromPointer(event.clientX);
  };

  const handlePointerEnd = (event: ReactPointerEvent<HTMLDivElement>): void => {
    if (!draggingRef.current) {
      return;
    }
    draggingRef.current = false;
    if (event.currentTarget.hasPointerCapture?.(event.pointerId)) {
      event.currentTarget.releasePointerCapture(event.pointerId);
    }
  };

  const handleKeyDown = (event: ReactKeyboardEvent<HTMLDivElement>): void => {
    if (event.key === "ArrowLeft") {
      event.preventDefault();
      onRatioChange(clampSplitRatio(clampedRatio - KEYBOARD_STEP));
    } else if (event.key === "ArrowRight") {
      event.preventDefault();
      onRatioChange(clampSplitRatio(clampedRatio + KEYBOARD_STEP));
    }
  };

  return (
    <div ref={containerRef} className="split-pane" style={paneStyle}>
      <section className="split-pane__left" aria-label="Search results pane">
        {left}
      </section>

      <div
        role="separator"
        tabIndex={0}
        className="split-pane__divider"
        aria-orientation="vertical"
        aria-label="Resize results and details panes"
        aria-valuemin={Math.round(MIN_SPLIT_RATIO * 100)}
        aria-valuemax={Math.round(MAX_SPLIT_RATIO * 100)}
        aria-valuenow={Math.round(clampedRatio * 100)}
        onPointerDown={handlePointerDown}
        onPointerMove={handlePointerMove}
        onPointerUp={handlePointerEnd}
        onPointerCancel={handlePointerEnd}
        onLostPointerCapture={() => {
          draggingRef.current = false;
        }}
        onKeyDown={handleKeyDown}
      />

      <section className="split-pane__right" aria-label="Torrent details pane">
        {right}
      </section>
    </div>
  );
}
