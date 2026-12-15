import { Home, Plane } from 'lucide-react';
import s from './research.module.css';

export function RecentOpponent({ venue, opponent }: { venue: 'home' | 'away'; opponent: string }) {
    const home = venue === 'home';
    return <span className={s.recentOpponent}>
        <span className={s.recentVenue} aria-label={home ? 'Home game' : 'Away game'}>
            {home ? <Home size={15} aria-hidden="true"/> : <Plane size={15} aria-hidden="true"/>}
            <span aria-hidden="true">{home ? 'Home' : 'Away'}</span>
        </span>
        <span>{home ? 'vs' : 'at'} {opponent}</span>
    </span>;
}
