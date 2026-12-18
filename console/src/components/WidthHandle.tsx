import { useRef } from "react";

export function WidthHandle({ label, width, min, max, onChange, onReset }: {
  label: string;
  width: number;
  min: number;
  max: number;
  onChange: (value: number) => void;
  onReset: () => void;
}) {
  const origin = useRef(0);
  const resize = (next: number) => onChange(Math.max(min, Math.min(max, Math.round(next))));
  return (
    <span
      className="width-handle"
      role="separator"
      aria-label={label}
      aria-orientation="vertical"
      aria-valuenow={width}
      aria-valuemin={min}
      aria-valuemax={max}
      tabIndex={0}
      title={label + " · Drag or use arrow keys · Double-click to reset"}
      onDoubleClick={onReset}
      onPointerDown={(e) => {
        if (e.button !== 0) return;
        origin.current = e.clientX - width;
        e.currentTarget.setPointerCapture(e.pointerId);
      }}
      onPointerMove={(e) => {
        if (e.currentTarget.hasPointerCapture(e.pointerId)) resize(e.clientX - origin.current);
      }}
      onKeyDown={(e) => {
        if (e.key === "Enter") onReset();
        else if (e.key === "ArrowLeft") resize(width - 16);
        else if (e.key === "ArrowRight") resize(width + 16);
        else return;
        e.preventDefault();
      }}
    />
  );
}
