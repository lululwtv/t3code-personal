export function isNonRequest(text: string) {
  const parts = text
    .trim()
    .split(/(?:[?!.]\s+|\n+)/u)
    .filter(Boolean);
  return parts.every((part) =>
    /^(?:(?:did|has|had|are|is|was|were)\b|(?:have|do|does)\s+(?:we|you|they|it|he|she|i|this|that|there)\b|(?:what|when|where|why|who|how)\b|(?:can|could|would|will)\s+(?!you\b)|(?:thanks|thank you|ok|okay|got it)[.!?]*$)/iu.test(
      part,
    ),
  );
}
