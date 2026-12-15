with

source as (

    select * from {{ source('ecom', 'raw_tweets') }}

),

renamed as (

    select

        ----------  ids
        id as tweet_id,
        user_id as customer_id,

        ---------- text
        content,

        ---------- timestamps
        tweeted_at

    from source

)

select * from renamed
