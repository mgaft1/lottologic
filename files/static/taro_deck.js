const major = [
  ["The Fool", "a fresh beginning, curiosity, and a willingness to take a thoughtful leap", "a pause before starting, or a need to look more carefully before leaping"],
  ["The Magician", "resourcefulness, focus, and the ability to turn intention into action", "scattered energy or a need to use your abilities more deliberately"],
  ["The High Priestess", "intuition, patience, and attention to what has not yet been said", "a hidden factor or an inner signal that is being ignored"],
  ["The Empress", "growth, care, creativity, and a supportive environment", "overextension or a reminder to replenish your own energy"],
  ["The Emperor", "structure, boundaries, and practical leadership", "rigidity or a structure that needs to become more flexible"],
  ["The Hierophant", "tradition, shared values, and learning from established wisdom", "a reason to question convention and find a more personal path"],
  ["The Lovers", "alignment, meaningful choice, and honest connection", "mixed priorities or a choice that calls for clearer values"],
  ["The Chariot", "determination, direction, and disciplined forward movement", "competing impulses or an effort that needs steadier control"],
  ["Strength", "quiet courage, patience, and compassionate self-command", "self-doubt or a moment to choose gentleness over force"],
  ["The Hermit", "reflection, perspective, and a useful step back from noise", "isolation or a need to bring your insight back into conversation"],
  ["Wheel of Fortune", "a turning point, changing circumstances, and a new cycle", "resistance to change or a recurring pattern worth noticing"],
  ["Justice", "fairness, accountability, and clear-eyed decision making", "an imbalance or a detail that should be examined honestly"],
  ["The Hanged Man", "a pause, a different viewpoint, and the value of letting go", "stagnation or a delay that has stopped being useful"],
  ["Death", "transition, closure, and making room for a necessary new chapter", "holding tightly to something whose season is ending"],
  ["Temperance", "balance, moderation, and the patient blending of different needs", "excess or a situation that needs a calmer pace"],
  ["The Devil", "attachment, temptation, and an opportunity to reclaim choice", "loosening an old grip and recognizing that change is possible"],
  ["The Tower", "a sudden truth, a shake-up, and the clearing of an unstable foundation", "avoiding a needed change or rebuilding after disruption"],
  ["The Star", "hope, renewal, and a return to a guiding sense of purpose", "discouragement or a need to reconnect with what restores you"],
  ["The Moon", "uncertainty, imagination, and the need to move carefully through ambiguity", "confusion beginning to lift or a fear ready to be named"],
  ["The Sun", "clarity, warmth, confidence, and a reason for optimism", "a delayed success or a reminder not to overlook simple joy"],
  ["Judgement", "reflection, awakening, and a chance to answer a meaningful call", "hesitation to learn from the past or to make a final decision"],
  ["The World", "completion, integration, and recognition of how far you have come", "unfinished business or one last step before closure"]
];
const suits = {
  Wands: ["energy, initiative, and creative momentum", "rushed effort or energy that needs a clearer aim"],
  Cups: ["emotion, relationships, and intuitive understanding", "an emotional block or a feeling that deserves honest attention"],
  Swords: ["thought, communication, and a need for clarity", "mental strain, crossed signals, or a belief worth reconsidering"],
  Pentacles: ["practical matters, resources, and steady progress", "a practical delay or a need to review priorities"]
};
const ranks = [
  ["Ace", "a new opening"], ["Two", "a choice or partnership"], ["Three", "early growth and collaboration"],
  ["Four", "stability and consolidation"], ["Five", "a challenge that reveals what matters"], ["Six", "adjustment and forward movement"],
  ["Seven", "assessment and patience"], ["Eight", "focused effort and development"], ["Nine", "experience approaching completion"],
  ["Ten", "a cycle reaching its result"], ["Page", "curiosity and a message"], ["Knight", "active pursuit"],
  ["Queen", "mature understanding"], ["King", "responsibility and command"]
];
const positions = [
  ["Background", "The background of your question is shaped by"],
  ["Present", "Your present situation asks you to consider"],
  ["Direction", "A useful direction from here is suggested by"]
];
const suitSymbols = { Wands: "&#10038;", Cups: "&#9829;", Swords: "&#10013;", Pentacles: "&#9670;" };

const deck = major.map((card, index) => ({
  name: card[0], upright: card[1], reversed: card[2], group: "Major Arcana", symbol: roman(index), number: index
}));
for (const [suit, meanings] of Object.entries(suits)) {
  ranks.forEach(([rank, rankMeaning], index) => deck.push({
    name: `${rank} of ${suit}`,
    upright: `${rankMeaning}, expressed through ${meanings[0]}`,
    reversed: `${rankMeaning}, but with ${meanings[1]}`,
    group: suit,
    symbol: suitSymbols[suit],
    number: index + 1
  }));
}

function roman(number) {
  if (number === 0) return "0";
  const values = [[10, "X"], [9, "IX"], [5, "V"], [4, "IV"], [1, "I"]];
  let result = "";
  for (const [value, digit] of values) while (number >= value) { result += digit; number -= value; }
  return result;
}

function shuffledDeck() {
  const cards = [...deck];
  for (let i = cards.length - 1; i > 0; i--) {
    const random = new Uint32Array(1);
    crypto.getRandomValues(random);
    const j = random[0] % (i + 1);
    [cards[i], cards[j]] = [cards[j], cards[i]];
  }
  return cards;
}

function drawSpread() {
  return shuffledDeck().slice(0, 3).map(card => ({ ...card, isReversed: Math.random() < 0.32 }));
}

if (typeof module !== "undefined") module.exports = {deck, drawSpread};
