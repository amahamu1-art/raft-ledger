// Motion that needs JavaScript. Everything is visible without it: a block is only
// hidden once this code runs, and only while it is still below the screen.

import { useEffect, type RefObject, useState } from "react";
import { flushSync } from "react-dom";

const prefersStill = () => matchMedia("(prefers-reduced-motion: reduce)").matches;

/** Lets every [data-reveal] block rise into place the first time it is seen. */
export function useReveals() {
  useEffect(() => {
    document.documentElement.classList.add("js"); // the hidden states in site.css need it
    if (prefersStill()) return;
    const blocks = [...document.querySelectorAll<HTMLElement>("[data-reveal]")];
    const observer = new IntersectionObserver(
      (entries) => {
        for (const entry of entries) {
          if (!entry.isIntersecting) continue;
          (entry.target as HTMLElement).dataset.reveal = "seen";
          observer.unobserve(entry.target);
        }
      },
      { rootMargin: "0px 0px -12%" },
    );
    for (const block of blocks) {
      if (block.getBoundingClientRect().top < innerHeight) continue;
      block.dataset.reveal = "waiting";
      observer.observe(block);
    }
    return () => {
      observer.disconnect();
      for (const block of blocks) block.dataset.reveal = "";
    };
  }, []);
}

/**
 * The number of the list item that is at the reading line. Without JavaScript it
 * is the last one, which shows the finished picture.
 */
export function useStepInView(list: RefObject<HTMLElement | null>, last: number): number {
  const [step, setStep] = useState(last);
  useEffect(() => {
    const items = [...list.current!.children];
    if (items[0].getBoundingClientRect().top > innerHeight / 2) setStep(1);
    const observer = new IntersectionObserver(
      (entries) => {
        for (const entry of entries) {
          if (entry.isIntersecting) setStep(items.indexOf(entry.target) + 1);
        }
      },
      { rootMargin: "-60% 0px -39%" }, // a thin line, a little below the middle
    );
    items.forEach((item) => observer.observe(item));
    return () => observer.disconnect();
  }, [list]);
  return step;
}

/** Makes a change to the page, and lets the new look spread out from a point. */
export function spreadFrom(origin: Element | null, change: () => void) {
  if (!document.startViewTransition || !origin || prefersStill()) {
    change();
    return;
  }
  const box = origin.getBoundingClientRect();
  const x = box.left + box.width / 2;
  const y = box.top + box.height / 2;
  const reach = Math.hypot(Math.max(x, innerWidth - x), Math.max(y, innerHeight - y));
  document
    .startViewTransition(() => flushSync(change))
    .ready.then(() =>
      document.documentElement.animate(
        { clipPath: [`circle(0 at ${x}px ${y}px)`, `circle(${reach}px at ${x}px ${y}px)`] },
        { duration: 600, easing: "cubic-bezier(0.65, 0, 0.35, 1)", pseudoElement: "::view-transition-new(root)" },
      ),
    )
    .catch(() => {}); // the change itself has been made
}
