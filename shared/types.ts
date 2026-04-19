export interface OrderCreatePayload {
    id: string;
    price: number;
    item: {
        id: string;
        name: string;
    }[];
}

export interface OrderDeletePayload {
    id: string;
    cancelledAt: string; // ISO date string
}