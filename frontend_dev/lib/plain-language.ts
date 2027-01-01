import { clockLabel, type LiveState, type TrackStatus } from './live';
import type { Card } from './research';
import type { EvidenceOption } from './evidence-controls';

// Plain words for the Matches screen (Jan 2027 beta feedback: "too sophisticated").
// Each insight reads as a sentence a casual fan would say, with the team's name.

type Insight = NonNullable<Card['pick']>;
const goals = (n: number) => n === 1 ? '1 goal' : `${n} goals`;

/** The event a goals market is about, worded to follow "chance": "of 2+ goals", "Molde win". */
export function plainMarket(market: string): string | null {
    if (market === 'BTTS Yes') return 'both teams score';
    const result = market.match(/^(.*) (Win|Double Chance)$/);
    if (result) return result[2] === 'Win' ? `${result[1]} win` : `${result[1]} don't lose`;
    const line = market.match(/^(.*) (Over|Under) (\d+(?:\.\d)?)$/);
    if (line) {
        const [, who, side, value] = line;
        const over = Math.floor(Number(value)) + 1, under = Math.floor(Number(value));
        if (who === 'Match') return side === 'Over' ? `of ${over}+ goals` : under === 0 ? 'of no goals' : `of ${goals(under)} or fewer`;
        if (side === 'Over') return over === 1 ? `${who} score` : `${who} score ${over}+ goals`;
        return under === 0 ? `${who} don't score` : `${who} score ${goals(under)} or fewer`;
    }
    const range = market.match(/^(.*) Goals (\d+)-(\d+)$/);
    if (range) return range[1] === 'Match' ? `of ${range[2]} to ${range[3]} goals` : `${range[1]} score ${range[2]} to ${range[3]} goals`;
    return null;
}

// Past-tense phrases for a team's record: "Molde scored in 9 of 10 home games".
const patternVerbs: Record<string, string> = {
    win: 'won', loss: 'lost', draw: 'drew', unbeaten: 'were unbeaten in', winless: 'went without a win in',
    goalless: 'failed to score in', clean_sheet: 'kept a clean sheet in', score_1goal: 'scored in',
    score_2goals: 'scored 2+ goals in', concede_1: 'let in a goal in', concede_2: 'let in 2+ goals in',
    BTTS: 'saw both teams score in', halftime_win: 'were winning at half-time in',
};
function patternVerb(event: string): string | null {
    if (patternVerbs[event]) return patternVerbs[event];
    const line = event.match(/^(Over|Under)_(\d)_(\d)$/);
    if (!line) return null;
    const value = Number(`${line[2]}.${line[3]}`);
    return line[1] === 'Over' ? `saw ${Math.floor(value) + 1}+ goals in` : `saw ${goals(Math.floor(value))} or fewer in`;
}

/** One plain sentence for a match's leading insight, or null when none can be worded. */
export function plainInsight(pick: Insight): string | null {
    if (pick.list === 'strength') {
        const favourite = pick.favourite || pick.big_dog;
        return favourite ? `${favourite} are clear favourites` : null;
    }
    if (pick.list === 'goals') {
        const phrase = plainMarket(pick.market || '');
        return phrase ? `${Math.round((pick.probability ?? 0) * 100)}% chance ${phrase}` : null;
    }
    const verb = patternVerb(pick.event || '');
    if (!verb || !pick.team || pick.k == null || !pick.n) return null;
    const venue = pick.context === 'home' ? 'home games' : pick.context === 'away' ? 'away games' : 'games';
    return `${pick.team} ${verb} ${pick.k} of ${pick.n} ${venue} this season`;
}

/** The live check on a list row: "Came true" in place of the betting word "Landed". */
export function plainTrack(status: TrackStatus) {
    return status === 'landed' ? 'Came true' : status === 'missed' ? "Didn't happen" : status === 'on_track' ? 'On course' : 'Not yet';
}

// The data provider's status codes, for rows without a live feed.
const statusWords: Record<string, string> = {
    TBD: 'Time TBC', '1H': '1st half', '2H': '2nd half', ET: 'Extra time', BT: 'Extra-time break', P: 'Penalties',
    LIVE: 'Live', AET: 'After extra time', PEN: 'After penalties',
};
/** The time column: HT and FT stay, every other code becomes words. */
export function plainClock(state: Pick<LiveState, 'status' | 'minute' | 'extra'>) {
    if (state.minute != null && ['1H', '2H', 'ET'].includes(state.status)) return clockLabel(state);
    if (statusWords[state.status]) return statusWords[state.status];
    return clockLabel(state);
}

/** Filter options in the same words as the insight line. */
export function plainOption(option: EvidenceOption): EvidenceOption {
    return { ...option, label: plainOptionLabel(option), group: plainGroup(option.group) };
}
const patternOptions: Record<string, string> = {
    win: 'Won', loss: 'Lost', draw: 'Drew', unbeaten: 'Unbeaten', winless: 'Without a win', goalless: 'Failed to score',
    clean_sheet: 'Kept a clean sheet', score_1goal: 'Scored', score_2goals: 'Scored 2+ goals', concede_1: 'Let in a goal',
    concede_2: 'Let in 2+ goals', BTTS: 'Both teams scored', halftime_win: 'Winning at half-time',
};
function plainOptionLabel(option: EvidenceOption) {
    if (option.key === 'strength:big_dog') return 'Clear favourite';
    if (option.key.startsWith('patterns:')) {
        const event = option.key.slice('patterns:'.length);
        if (patternOptions[event]) return patternOptions[event];
        const line = event.match(/^(Over|Under)_(\d)_(\d)$/);
        if (line) { const value = Number(`${line[2]}.${line[3]}`); return line[1] === 'Over' ? `${Math.floor(value) + 1}+ goals in the game` : `${goals(Math.floor(value))} or fewer in the game`; }
        return option.label;
    }
    const label = option.label;
    if (label === 'BTTS Yes') return 'Both teams score';
    if (label === 'Team Win') return 'Team to win';
    if (label === 'Team Double Chance') return "Team won't lose";
    if (label === 'Team to score 1+ goal') return 'Team to score';
    const line = label.match(/^(Match|Team) (Over|Under) (\d+(?:\.\d)?)$/i);
    if (line) {
        const value = Number(line[3]);
        const count = line[2].toLowerCase() === 'over' ? `${Math.floor(value) + 1}+ goals` : `${goals(Math.floor(value))} or fewer`;
        return line[1].toLowerCase() === 'match' ? `${count} in the match` : `Team to score ${count}`;
    }
    const range = label.match(/^Match Goals (\d+)-(\d+)$/);
    if (range) return `${range[1]} to ${range[2]} goals in the match`;
    return label;
}
function plainGroup(group: string) {
    if (group === 'Team strength') return 'Favourites';
    if (group === 'Goals outlook · Team goals') return 'Goals · One team';
    if (group === 'Goals outlook · Match goals') return 'Goals · Whole match';
    return group.replace(/^Team patterns · /, 'Team form · ');
}

/** "America/Vancouver" → "Vancouver time". */
export function zoneName(zone: string | null) {
    if (!zone) return 'Local time';
    if (zone === 'UTC') return 'UTC';
    return `${zone.split('/').pop()!.replace(/_/g, ' ')} time`;
}
