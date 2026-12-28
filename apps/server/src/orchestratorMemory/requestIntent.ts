export function isNonRequest(text: string) {
  const parts = text
    .trim()
    .replace(/^back to [^,.!?;:\n]+[.?!]\s+(?=what\b)/iu, "")
    .split(/(?:[?!.]\s+|\n+)/u)
    .map((part) => part.trim().replace(/^(?:(?:ok|nice|so|now|bro|yo)[\s,]+)+/iu, ""))
    .filter(Boolean);
  return parts.every(
    (part) =>
      /^(?:wait[ ,]+what|r we done)[.!?]*$/iu.test(part) ||
      /^(?:any updates?[.!?]*$|(?:this|that|it)\b[^?]*\?$|(?:did|has|had|are|is|was|were)\b|(?:have|do|does)\s+(?:we|you|they|it|he|she|i|this|that|there)\b|(?:what|when|where|why|who|how)\b|(?:can|could|would|will)\s+(?!you\b)|(?:thanks|thank you|ok|okay|got it)[.!?]*$)/iu.test(
        part,
      ),
  );
}
