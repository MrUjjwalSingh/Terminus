import { SupabaseClient } from "@supabase/supabase-js";
import { supabase } from "../config/supabase";

export const saveConfirmedMatch = async({matchId , match , reqA})=>{
    const platformFee = Number(match.feeA) + Number(match.feeB);
    const {data , error} = await supabase
        .from('matches')
        .insert([
            {
                id : matchId,
                user_a : match.user_a,
                user_b : match.user_b,
                queue_key : match.queue_key,
                pickup_lat : reqA?.pickup_lat ? parseFloat(reqA.pickup_lat) : null,
                pickup_lng : reqA?.pickup_lng ? parseFloat(reqA.pickup_lng) : null,
                dest_lat : reqA?.dest_lat ? parseFloat(reqA.dest_lat) : null,
                dest_lng : reqA?.dest_lng ? parseFloat(reqA.dest_lng) : null,
                sharedFare : Math.round(Number(match.sharedFare)),
                final_bill_a : Math.round(Number(match.finalBillA)),
                final_bill_b : Math.round(Number(match.finalBillB)),
                platform_fee : platformFee,
                status : 'confirmed'
            }
        ])
        .select().single()

        if(error()){
            throw new Error(`Supabase insert failed : ${error.message}`);
        }

    return data;
}